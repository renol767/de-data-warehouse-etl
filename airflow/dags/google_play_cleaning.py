"""
Cleaning transformations for the Google Play Store dataset.

This module mirrors the core logic found in the Jupyter notebook, translated to
deterministic pandas steps suitable for automated ETL.
"""

import re
import logging
from datetime import date
from typing import Tuple

import numpy as np
import pandas as pd


def _to_numeric(series: pd.Series) -> pd.Series:
    """Convert a series to numeric, coercing invalid values to NaN."""
    return pd.to_numeric(series, errors="coerce")


def clean_googleplay_df(df: pd.DataFrame) -> pd.DataFrame:
    """Replicate core cleaning logic from the notebook.

    Input columns (raw):
      App, Category, Rating, Reviews, Size, Installs, Type, Price,
      Content Rating, Genres, Last Updated, Current Ver, Android Ver

    Output: cleaned DataFrame with normalized types and extra derived columns.
    """

    log = logging.getLogger("google_play_dw.cleaning")
    log.info("Cleaning start: rows=%s, cols=%s", df.shape[0], df.shape[1])
    # Normalize column names
    df = df.copy()
    df.columns = df.columns.str.replace(" ", "_")

    # Size: convert k/M suffixed quantities to scientific format then numeric
    # Also handle special tokens observed in the source data.
    df["Size"] = (
        df["Size"].astype(str)
        .str.replace("k", "e+3", regex=False)
        .str.replace("M", "e+6", regex=False)
    )
    df["Size"] = df["Size"].replace("Varies with device", np.nan)
    df["Size"] = df["Size"].replace("1,000+", 1000)
    df["Size"] = _to_numeric(df["Size"])  # coerce errors to NaN

    # Installs: strip '+', commas; convert to numeric; handle the 'Free' noise token
    df["Installs"] = (
        df["Installs"].astype(str).str.strip("+").str.replace(",", "", regex=False)
    )
    df["Installs"] = df["Installs"].replace("Free", np.nan)
    df["Installs"] = _to_numeric(df["Installs"]).astype("float64")

    # Reviews: drop non-numeric rows then convert to integer-like dtype
    is_numeric_reviews = df["Reviews"].astype(str).str.isnumeric()
    if not is_numeric_reviews.all():
        df = df[is_numeric_reviews].copy()
    df["Reviews"] = _to_numeric(df["Reviews"]).astype("float64")

    # Rating: ensure numeric
    if "Rating" in df.columns:
        df["Rating"] = _to_numeric(df["Rating"]).astype("float64")

    # Price: strip '$' and convert to numeric
    df["Price"] = df["Price"].astype(str).str.strip("$")
    df["Price"] = _to_numeric(df["Price"]).astype("float64")

    # Genres: split into primary/secondary based on ';'
    sep = ";"
    df["Pri_Genres"] = df["Genres"].astype(str).apply(lambda x: x.split(sep)[0])
    df["Sec_Genres"] = df["Genres"].astype(str).apply(lambda x: x.split(sep)[-1])

    # Last_Updated: parse to datetime, then compute days since update
    dt = pd.to_datetime(df["Last_Updated"], errors="coerce")
    df["Last_Updated"] = dt.dt.date
    # timedelta in days from today
    today = date.today()
    df["Last_Updated_Days"] = (
        dt.apply(lambda x: (today - x.date()).days if pd.notnull(x) else np.nan)
        .astype("float64")
    )

    # Android version begin/end
    def _begin(v: str) -> str:
        s = str(v)
        return s.split(" and ")[0].split(" - ")[0]

    def _end(v: str) -> str:
        s = str(v)
        return s.split(" and ")[-1].split(" - ")[-1]

    df["Version_begin"] = df["Android_Ver"].apply(_begin).replace("4.4W", "4.4")
    df["Version_end"] = df["Android_Ver"].apply(_end)

    # Current_Ver updated using regex similar to the notebook
    def _current_ver_updated(x: str) -> str:
        s = "Varies with device" if x == "Varies with device" else str(x)
        if s == "Varies with device" or s.lower() == "nan":
            return "Varies with device"
        try:
            m = re.findall(r"^[0-9]\.[0-9]|[\d]|\W*", s)[0]
            return m if m else s
        except Exception:
            return s

    df["Current_Ver_updated"] = (
        df["Current_Ver"].replace(np.nan, "Varies with device").apply(_current_ver_updated)
    )

    # Final type casts (ClickHouse friendly)
    # Use pandas dtypes that map cleanly when converting to Python records
    cast_map: Tuple[Tuple[str, str], ...] = (
        ("Reviews", "Int64"),
        ("Installs", "Int64"),
        ("Last_Updated_Days", "Int64"),
        ("Rating", "float64"),
        ("Price", "float64"),
        ("Size", "float64"),
    )
    for col, dtype in cast_map:
        if col in df.columns:
            try:
                df[col] = df[col].astype(dtype)
            except Exception:
                # Leave as-is if casting fails; we'll coerce on load
                pass

    log.info("Cleaning complete: rows=%s, cols=%s", df.shape[0], df.shape[1])
    return df
