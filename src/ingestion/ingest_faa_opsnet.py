from pathlib import Path
import pandas as pd


def ingest_faa_opsnet():
    project_root = Path(__file__).resolve().parents[2]

    input_file = project_root / "data/raw/WEB-Report-14161.xls"
    output_dir = project_root / "data/processed"
    output_dir.mkdir(parents=True, exist_ok=True)

    output_file = output_dir / "faa_opsnet_daily_2024.csv"

    # Read the original FAA HTML report
    tables = pd.read_html(str(input_file), header=None)
    raw = tables[0].iloc[:, :11].copy()

    raw.columns = [
        "date",
        "airport",
        "air_carrier",
        "air_taxi",
        "general_aviation",
        "military",
        "total_itinerant",
        "local_civil",
        "local_military",
        "total_local",
        "total_operations"
    ]

    # Remove subtotal and total rows
    raw["date"] = pd.to_datetime(
        raw["date"], format="%m/%d/%Y", errors="coerce"
    )

    raw = raw.dropna(subset=["date"])

    raw["airport"] = raw["airport"].astype(str).str.strip()
    raw = raw[raw["airport"].str.fullmatch(r"[A-Z]{3}")]

    # Convert operation counts to numbers
    numeric_columns = raw.columns[2:]

    for column in numeric_columns:
        raw[column] = pd.to_numeric(raw[column], errors="coerce")

    # Remove duplicates and sort
    raw = raw.drop_duplicates(subset=["date", "airport"])
    raw = raw.sort_values(["date", "airport"])

    raw["date"] = raw["date"].dt.strftime("%Y-%m-%d")

    # Save cleaned data
    raw.to_csv(output_file, index=False)

    print("FAA OPSNET ingestion completed.")
    print("Total records:", len(raw))
    print("Unique airports:", raw["airport"].nunique())
    print("Output file:", output_file)


if __name__ == "__main__":
    ingest_faa_opsnet()
