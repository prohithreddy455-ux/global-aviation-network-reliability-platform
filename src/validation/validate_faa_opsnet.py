from pathlib import Path
import pandas as pd


def validate_faa_opsnet():

    project_root = Path(__file__).resolve().parents[2]

    input_file = (
        project_root / "data/processed/faa_opsnet_daily_2024.csv"
    )

    df = pd.read_csv(input_file)

    airport_count = df["airport"].nunique()

    duplicate_count = df.duplicated(
        subset=["date", "airport"]
    ).sum()

    missing_count = df.isnull().sum().sum()

    numeric_columns = df.select_dtypes(
        include="number"
    ).columns

    negative_count = (
        df[numeric_columns] < 0
    ).sum().sum()

    df["date"] = pd.to_datetime(df["date"])

    actual_days = df["date"].nunique()

    daily_counts = df.groupby("date")["airport"].nunique()

    complete_days = (daily_counts == 10).sum()

    checks = {
        "10 airports": airport_count == 10,
        "No duplicates": duplicate_count == 0,
        "No missing values": missing_count == 0,
        "No negative values": negative_count == 0,
        "366 days covered": actual_days == 366,
        "10 airports every day": complete_days == 366
    }

    print("FAA OPSNET DATA QUALITY REPORT")
    print("--------------------------------")

    for check, passed in checks.items():
        print(("PASS" if passed else "FAIL"), "-", check)

    print("--------------------------------")
    print(
        "OVERALL:",
        "PASSED" if all(checks.values()) else "FAILED"
    )


if __name__ == "__main__":
    validate_faa_opsnet()
