import os
from pathlib import Path
import pandas as pd
import snowflake.connector
import toml


def load_snowflake_config() -> dict:
    secrets_path = Path(__file__).resolve().parent / ".streamlit" / "secrets.toml"
    if not secrets_path.exists():
        raise FileNotFoundError(f"Secrets file not found at: {secrets_path}")
    cfg = toml.load(secrets_path)
    if "snowflake" not in cfg:
        raise KeyError("Missing [snowflake] section in .streamlit/secrets.toml")
    return cfg["snowflake"]


def clean_columns(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    df.columns = [str(c).lower().strip() for c in df.columns]
    return df.loc[:, ~df.columns.duplicated()]


def export_marts_to_backup(output_dir: str = "data/secops_backup", save_csv: bool = False) -> None:
    sf = load_snowflake_config()
    out_path = Path(__file__).resolve().parent / output_dir
    out_path.mkdir(parents=True, exist_ok=True)

    queries = {
        "minute_anomaly": "SELECT * FROM SECOPPS_DB.DBT_SECOPS.MARTS_SECOPS_MINUTES_ANOMALY_FAETURES",
        "hourly_traffic": "SELECT * FROM SECOPPS_DB.DBT_SECOPS.MARTS_SECOPS_HOURLY_TRAFFIC_SUMMARY",
        "ip_threat": "SELECT * FROM SECOPPS_DB.DBT_SECOPS.MARTS_SECOPS_IP_THREAT_PROFILE",
    }

    conn = snowflake.connector.connect(
        user=sf["user"],
        password=sf["password"],
        account=sf["account"],
        warehouse=sf["warehouse"],
        database=sf["database"],
        schema=sf["schema"],
    )

    try:
        for name, sql in queries.items():
            raw_df = pd.read_sql(sql, conn)
            df = clean_columns(raw_df)

            parquet_file = out_path / f"{name}_backup.parquet"
            df.to_parquet(parquet_file, index=False)
            print(f"[OK] Saved {len(df):,} rows -> {parquet_file}")

            if save_csv:
                csv_file = out_path / f"{name}_backup.csv"
                df.to_csv(csv_file, index=False)
                print(f"[OK] Saved CSV -> {csv_file}")
    finally:
        conn.close()


if __name__ == "__main__":
    export_marts_to_backup(save_csv=False)