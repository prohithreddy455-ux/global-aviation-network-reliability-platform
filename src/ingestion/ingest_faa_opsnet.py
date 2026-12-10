from pathlib import Path
import pandas as pd


def ingest_faa_opsnet():
    # File locations
    project_root = Path(__file__).resolve().parents[2]

    input_file = (
        project_root / "data" / "raw" / "WEB-Report-14161.xls"
    )

    output_dir = project_root / "data" / "processed"
    output_dir.mkdir(parents=True, exist_ok=True)

    output_file = output_dir / "faa_opsnet_daily_2024.csv"

    # Read original FAA HTML report
    tables = pd.read_html(str(input_file), header=None)
    raw = tables[0]

    # Extract report data
    df = raw.iloc[2:, :11].copy()

    df.columns = [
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

    # Keep valid daily airport records only
    df["date"] = pd.to_datetime(
        df["date"], format="%m/%d/%Y", errors="coerce"
    )

    df["airport"] = df["airport"].astype(str).str.strip()

    df = df.dropna(subset=["date"])
    df = df[df["airport"].str.fullmatch(r"[A-Z]{3}")]

    # Convert operation counts to numeric values
    numeric_columns = df.columns[2:]

    for column in numeric_columns:
        df[column] = pd.to_numeric(
            df[column].astype(str).str.replace(",", ""),
            errors="coerce"
        )

    # Remove duplicates and sort records
    df = df.drop_duplicates(subset=["date", "airport"])
    df = df.sort_values(["date", "airport"])

    # Save clean CSV
    df["date"] = df["date"].dt.strftime("%Y-%m-%d")
    df.to_csv(output_file, index=False)

    print("FAA OPSNET ingestion completed.")
    print(f"Records: {len(df)}")
    print(f"Airports: {df['airport'].nunique()}")
    print(f"Output: {output_file}")


if __name__ == "__main__":
    ingest_faa_opsnet()
