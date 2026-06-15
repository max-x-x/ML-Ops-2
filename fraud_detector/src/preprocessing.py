import logging
import pickle

import numpy as np
import pandas as pd

logger = logging.getLogger(__name__)

DROP_COLS = ["name_1", "name_2", "street", "post_code"]
CATEGORICAL_COLS = ["gender", "merch", "cat_id", "one_city", "us_state", "jobs"]
CONTINUOUS_COLS = ["amount", "population_city", "distance"]
TIME_COLS = ["hour", "year", "month", "day_of_month", "day_of_week"]
EARTH_RADIUS_KM = 6371.0088

MODEL_FEATURES = [
    "hour", "year", "month", "day_of_month", "day_of_week",
    "gender_cat", "merch_cat", "cat_id_cat", "one_city_cat", "us_state_cat", "jobs_cat",
    "gender_cat_mean_enc", "merch_cat_mean_enc", "cat_id_cat_mean_enc",
    "one_city_cat_mean_enc", "us_state_cat_mean_enc", "jobs_cat_mean_enc",
    "hour_mean_enc", "year_mean_enc", "month_mean_enc",
    "day_of_month_mean_enc", "day_of_week_mean_enc",
    "amount_log", "population_city_log", "distance_log",
]


def load_artifacts(path):
    logger.info("Loading preprocessing artifacts: %s", path)
    with open(path, "rb") as f:
        return pickle.load(f)


def add_time_features(df):
    df["transaction_time"] = pd.to_datetime(df["transaction_time"])
    dt = df["transaction_time"].dt
    df["hour"] = dt.hour
    df["year"] = dt.year
    df["month"] = dt.month
    df["day_of_month"] = dt.day
    df["day_of_week"] = dt.dayofweek
    df.drop(columns="transaction_time", inplace=True)
    return df


def haversine_km(lat1, lon1, lat2, lon2):
    p = np.pi / 180.0
    a = (
        np.sin((lat2 - lat1) * p / 2.0) ** 2
        + np.cos(lat1 * p) * np.cos(lat2 * p) * np.sin((lon2 - lon1) * p / 2.0) ** 2
    )
    return 2.0 * EARTH_RADIUS_KM * np.arcsin(np.sqrt(a))


def add_distance_features(df):
    df["distance"] = haversine_km(
        df["lat"].to_numpy(),
        df["lon"].to_numpy(),
        df["merchant_lat"].to_numpy(),
        df["merchant_lon"].to_numpy(),
    )
    return df.drop(columns=["lat", "lon", "merchant_lat", "merchant_lon"])


def run_preproc(input_df, artifacts):
    cat_label_maps = artifacts["cat_label_maps"]
    mean_enc_maps = artifacts["mean_enc_maps"]
    impute_means = artifacts["impute_means"]

    df = input_df.copy()
    df = df.drop(columns=[c for c in DROP_COLS if c in df.columns])

    for col in CATEGORICAL_COLS:
        df[col + "_cat"] = df[col].map(cat_label_maps[col])
        df.drop(columns=col, inplace=True)

    df = add_time_features(df)

    mean_enc_cols = [c + "_cat" for c in CATEGORICAL_COLS] + TIME_COLS
    for col in mean_enc_cols:
        df[col] = df[col].fillna("cat_NAN")
        df[col + "_mean_enc"] = df[col].map(mean_enc_maps[col])

    df = add_distance_features(df)

    for col in CONTINUOUS_COLS:
        df[col] = df[col].fillna(impute_means[col])
        df[col + "_log"] = np.log(df[col] + 1)
        df.drop(columns=col, inplace=True)

    return df[MODEL_FEATURES]
