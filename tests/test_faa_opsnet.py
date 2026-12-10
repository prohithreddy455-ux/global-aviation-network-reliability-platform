from pathlib import Path
import pandas as pd


def test_faa_opsnet_dataset():

    project_root = Path(__file__).resolve().parents[1]

    file_path = (
        project_root / "data/processed/faa_opsnet_daily_2024.csv"
    )

    df = pd.read_csv(file_path)

    # Check total records
    assert len(df) == 3660

    # Check unique airports
    assert df["airport"].nunique() == 10

    # Check duplicate records
    assert df.duplicated(
        subset=["date", "airport"]
    ).sum() == 0

    # Check missing values
    assert df.isnull().sum().sum() == 0

    # Check negative operation values
    numeric_columns = df.select_dtypes(
        include="number"
    ).columns

    assert (df[numeric_columns] < 0).sum().sum() == 0

    # Check date coverage
    dates = pd.to_datetime(df["date"])

    assert dates.nunique() == 366

    # Check daily airport coverage
    daily_counts = df.assign(date=dates).groupby("date")["airport"].nunique()

    assert (daily_counts == 10).all()
