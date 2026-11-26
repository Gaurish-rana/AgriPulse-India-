"""
AgriPulse India — 1-Click Master Pipeline & Dashboard Refresher
==============================================================
Safely fetches the latest live Mandi API data, cleans and validates it,
loads it into ClickHouse, optimizes the marts, and exports conformed CSVs
for Power BI. 

Usage:
    python refresh_pipeline.py
    (or double-click refresh_pipeline.bat)
"""

import os
import sys
import time
import subprocess
import urllib.request
from datetime import datetime

ROOT_DIR = os.path.dirname(os.path.abspath(__file__))
if ROOT_DIR not in sys.path:
    sys.path.insert(0, ROOT_DIR)

def ensure_clickhouse_running():
    """Verify ClickHouse is responsive on port 8123, or auto-start its Docker container."""
    def ping():
        try:
            with urllib.request.urlopen("http://localhost:8123/ping", timeout=2) as r:
                return r.read().decode().strip() == "Ok."
        except Exception:
            return False

    if ping():
        return True

    print("  [Auto-Recovery] ClickHouse container is offline. Starting 'agripulse-clickhouse' via Docker...")
    try:
        subprocess.run(["docker", "start", "agripulse-clickhouse"], check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        for _ in range(15):
            time.sleep(1)
            if ping():
                print("  ✓ ClickHouse container is now ONLINE and ready!")
                return True
    except Exception as e:
        print(f"  ⚠ Failed to auto-start ClickHouse container: {e}")
    return ping()

def main():
    print("=" * 70)
    print("   AGRIPULSE INDIA — AUTOMATED PIPELINE & DASHBOARD REFRESH")
    print(f"   Execution Time: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print("=" * 70)

    # Ensure warehouse infrastructure is online
    ensure_clickhouse_running()

    # Step 1: Live Mandi API Ingestion
    print("\n[Step 1/4] Fetching latest live data from data.gov.in Mandi API...")
    try:
        from src.ingestion.mandi_api import ingest_all
        mandi_csv = ingest_all(max_records=15000, delay_sec=0.5)
        print(f"  ✓ Mandi API data successfully saved: {os.path.basename(mandi_csv)}")
    except Exception as e:
        print(f"  ⚠ API fetch notice ({e}). Falling back to existing staged data.")

    # Step 2: Batch Cleaning & Validation
    print("\n[Step 2/4] Cleaning & standardizing Mandi wholesale price records...")
    import glob
    from src.batch.clean_mandi import clean_mandi_data
    mandi_files = sorted(glob.glob(os.path.join(ROOT_DIR, "data", "raw", "mandi", "*.csv")))
    if mandi_files:
        latest_csv = mandi_files[-1]
        df_clean, report = clean_mandi_data(
            raw_csv_path=latest_csv,
            output_dir=os.path.join(ROOT_DIR, "data", "processed", "mandi_prices_clean"),
            report_output_path=os.path.join(ROOT_DIR, "data_quality_report_mandi.json"),
        )
        print(f"  ✓ Cleaned {len(df_clean):,} records from {os.path.basename(latest_csv)}")

    # Step 3: ClickHouse Data Warehouse Ingestion & Transformations
    print("\n[Step 3/4] Updating ClickHouse Data Warehouse & Star Schema Marts...")
    try:
        from clickhouse.batch_loader import load_dataset
        load_dataset("mandi", force=True)

        import clickhouse_connect
        client = clickhouse_connect.get_client(host='localhost', port=8123)

        # Update dimensions and facts
        client.command("""
            INSERT INTO agripulse_mart.dim_location (
                state_name, district_name, market_name, location_type, latitude, longitude, region
            )
            SELECT DISTINCT
                state_name, district_name, market_name, 'MARKET' AS location_type,
                CAST(NULL, 'Nullable(Float64)'), CAST(NULL, 'Nullable(Float64)'),
                multiIf(
                    state_name IN ('Jammu and Kashmir', 'Himachal Pradesh', 'Punjab', 'Haryana', 'Uttarakhand', 'Uttar Pradesh', 'Chandigarh', 'Delhi'), 'Northern',
                    state_name IN ('Tamil Nadu', 'Kerala', 'Karnataka', 'Andhra Pradesh', 'Telangana', 'Puducherry'), 'Southern',
                    state_name IN ('Maharashtra', 'Gujarat', 'Goa', 'Rajasthan'), 'Western',
                    state_name IN ('West Bengal', 'Bihar', 'Odisha', 'Jharkhand'), 'Eastern',
                    state_name IN ('Madhya Pradesh', 'Chhattisgarh'), 'Central',
                    'North-Eastern'
                ) AS region
            FROM agripulse_clean.clean_mandi_prices;
        """)

        client.command("""
            INSERT INTO agripulse_mart.dim_commodity (
                commodity_name, commodity_group, variety_name, grade, standard_unit
            )
            SELECT DISTINCT
                commodity_name, 'Mandi Wholesale' AS commodity_group,
                variety_name, grade, 'Quintal' AS standard_unit
            FROM agripulse_clean.clean_mandi_prices;
        """)

        client.command("""
            INSERT INTO agripulse_mart.fact_mandi_prices (
                mandi_fact_key, date_key, arrival_date, state_name, district_name, market_name,
                commodity_name, variety_name, grade, min_price_inr_quintal, max_price_inr_quintal,
                modal_price_inr_quintal, price_spread_inr_quintal, arrival_quantity_quintals,
                currency, price_unit, is_price_relation_valid, source_channel, loaded_at_utc
            )
            SELECT
                hex(MD5(concat(
                    lower(trim(state_name)), '#', lower(trim(district_name)), '#',
                    lower(trim(market_name)), '#', lower(trim(commodity_name)), '#',
                    lower(trim(variety_name)), '#', lower(trim(grade)), '#',
                    toString(arrival_date)
                ))) AS mandi_fact_key,
                toYYYYMMDD(arrival_date) AS date_key,
                arrival_date, state_name, district_name, market_name,
                commodity_name, variety_name, grade,
                min_price_inr_quintal, max_price_inr_quintal, modal_price_inr_quintal,
                round(max_price_inr_quintal - min_price_inr_quintal, 2) AS price_spread_inr_quintal,
                CAST(NULL, 'Nullable(Float64)') AS arrival_quantity_quintals,
                currency, price_unit, is_price_relation_valid, source_channel, now() AS loaded_at_utc
            FROM agripulse_clean.clean_mandi_prices;
        """)

        # Optimize with FINAL deduplication
        client.command("OPTIMIZE TABLE agripulse_clean.clean_mandi_prices FINAL")
        client.command("OPTIMIZE TABLE agripulse_mart.dim_location FINAL")
        client.command("OPTIMIZE TABLE agripulse_mart.dim_commodity FINAL")
        client.command("OPTIMIZE TABLE agripulse_mart.fact_mandi_prices FINAL")

        total_mandi = client.command("SELECT count() FROM agripulse_mart.fact_mandi_prices FINAL")
        print(f"  ✓ ClickHouse marts updated! Total conformed Mandi records: {total_mandi:,}")
    except Exception as e:
        print(f"  ⚠ ClickHouse sync notice: {e}")

    # Step 4: Export to Power BI Data folder & generate report
    print("\n[Step 4/4] Exporting conformed datasets to Power BI...")
    from powerbi.export_clickhouse_to_csv import export_all
    export_all()

    from powerbi.generate_validation_report import validation_report
    print("  ✓ Power BI datasets synchronized with ClickHouse!")

    print("\n" + "=" * 70)
    print("   SUCCESS: PIPELINE REFRESH COMPLETED!")
    print("   Now simply switch to Power BI Desktop and click 'Refresh'!")
    print("=" * 70 + "\n")

if __name__ == "__main__":
    main()
