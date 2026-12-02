"""Rebuild the Macao Pulse data package from the archived DSEC manifest.

Run with the project virtual environment, which includes pandas and xlrd:

    python project_pipeline.py

The script is intentionally conservative: it downloads every source file named
in source_manifest.csv, verifies the recorded SHA-256 when present, and reads
the current-month or current-quarter value from the published workbook. It
does not alter the downloaded source files.
"""

from __future__ import annotations

import concurrent.futures
import csv
import hashlib
import re
import sys
import time
from pathlib import Path
from urllib.request import Request, urlopen

import pandas as pd


WORKSPACE = Path(__file__).resolve().parents[1]
SOURCE_MANIFEST = WORKSPACE / "data" / "source_manifest.csv"
PACKAGE = WORKSPACE
RAW = PACKAGE / "data" / "raw"
PROCESSED = PACKAGE / "data" / "processed"

MONTHS = {
    1: ("Jan.", "January"),
    2: ("Feb.", "February"),
    3: ("Mar.", "March"),
    4: ("Apr.", "April"),
    5: ("May", "May"),
    6: ("Jun.", "June"),
    7: ("Jul.", "July"),
    8: ("Aug.", "August"),
    9: ("Sep.", "Sept.", "September"),
    10: ("Oct.", "October"),
    11: ("Nov.", "November"),
    12: ("Dec.", "December"),
}

MARKET_ALIASES = {
    "mainland_china": ("Chinese mainland", "Mainland China"),
    "hong_kong": ("Hong Kong Special Administrative Region", "Hong Kong"),
    "taiwan": ("Taiwan region", "Taiwan"),
    "south_korea": ("Republic of Korea",),
    "philippines": ("Philippines",),
    "japan": ("Japan",),
    "usa": ("United States", "USA", "EUA"),
}

STAR_ALIASES = {
    "star_5_pct": ("5-star",),
    "star_4_pct": ("4-star",),
    "star_3_pct": ("3-star",),
    "star_2_pct": ("2-star",),
}

RETAIL_ALIASES = {
    "retail_motor_vehicles": ("Motor Vehicles",),
    "retail_department_stores": ("Department Stores", "Goods in Department Stores"),
    "retail_supermarkets": ("Supermarkets", "Goods in Supermarkets"),
    "retail_leather_goods": ("Leather Goods",),
    "retail_watches_jewellery": ("Watches, Clocks & Jewellery",),
    "retail_adults_clothing": ("Adults' Clothing",),
    "retail_cosmetics": ("Cosmetics & Sanitary Articles",),
    "retail_communication_equipment": ("Communication Equipment",),
}


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def download_one(row: dict[str, str]) -> tuple[str, bool, str]:
    target = RAW / row["filename"]
    target.parent.mkdir(parents=True, exist_ok=True)
    expected = row.get("sha256", "").strip().lower()
    if target.exists() and (not expected or sha256(target) == expected):
        return row["filename"], True, "cached"
    last_error = ""
    for attempt in range(4):
        try:
            req = Request(row["url"], headers={"User-Agent": "Mozilla/5.0 MacaoPulse/1.0"})
            with urlopen(req, timeout=90) as response:
                payload = response.read()
            target.write_bytes(payload)
            actual = sha256(target)
            if expected and actual != expected:
                # The catalog JSON files are regenerated server-side; their hashes
                # can change after the original archive date. Workbook files must
                # still pass the integrity check.
                if row["series"] == "catalog":
                    return row["filename"], True, f"catalog changed: {actual}"
                last_error = f"sha256 mismatch: {actual}"
                continue
            return row["filename"], True, "downloaded"
        except Exception as exc:
            last_error = str(exc)
            time.sleep(1.5 * (attempt + 1))
    return row["filename"], False, last_error


def download_sources(rows: list[dict[str, str]]) -> None:
    unique = {row["url"]: row for row in rows}
    rows_to_fetch = list(unique.values())
    print(f"Preparing {len(rows_to_fetch)} source files")
    failures = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
        futures = [pool.submit(download_one, row) for row in rows_to_fetch]
        for index, future in enumerate(concurrent.futures.as_completed(futures), 1):
            name, ok, detail = future.result()
            if not ok:
                failures.append((name, detail))
            if index % 25 == 0 or index == len(futures):
                print(f"  {index}/{len(futures)}")
    if failures:
        joined = "\n".join(f"  - {name}: {detail}" for name, detail in failures)
        raise RuntimeError(f"Could not fetch all source files:\n{joined}")


def normalize(value: object) -> str:
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return ""
    return re.sub(r"\s+", " ", str(value)).strip().lower()


def numeric(value: object) -> float:
    if value is None or pd.isna(value):
        return float("nan")
    if isinstance(value, (int, float)):
        return float(value)
    text = str(value).replace(",", "").strip()
    return float(text) if re.fullmatch(r"-?\d+(?:\.\d+)?", text) else float("nan")


def cell_text(row: pd.Series, start: int = 0, stop: int = 3) -> str:
    return " ".join(normalize(v) for v in row.iloc[start:stop])


def total_row(df: pd.DataFrame) -> int:
    for idx in range(min(50, len(df))):
        text = normalize(df.iat[idx, 0])
        if "grand total" in text or re.search(r"(^|\s)total(\s|$)", text):
            return idx
    preview = [normalize(v) for v in df.iloc[:15, 0].tolist()]
    raise ValueError(f"Could not find Total row; first column preview: {preview}")


def month_column(df: pd.DataFrame, year: int, month: int) -> int:
    abbreviations = MONTHS[month]
    header_candidates: list[tuple[int, int]] = []
    for r in range(min(16, len(df))):
        for c in range(df.shape[1]):
            text = normalize(df.iat[r, c])
            if any(normalize(a) in text for a in abbreviations):
                header_candidates.append((r, c))
    for header_row, header_col in sorted(header_candidates):
        for c in range(header_col, min(header_col + 4, df.shape[1])):
            for r in range(header_row, min(header_row + 3, len(df))):
                value = df.iat[r, c]
                text = normalize(value)
                if re.search(rf"(^|\D){year}(\D|$)", text):
                    return c
                if isinstance(value, (int, float)) and not pd.isna(value) and int(value) == year:
                    return c
        return header_col
    raise ValueError(f"Could not find {year}-{month:02d} month column")


def select_value(df: pd.DataFrame, aliases: tuple[str, ...], column: int) -> float:
    needles = [normalize(alias) for alias in aliases]
    for idx in range(len(df)):
        text = cell_text(df.iloc[idx])
        if any(needle in text for needle in needles):
            return numeric(df.iat[idx, column])
    return float("nan")


def first_numeric_in_column(df: pd.DataFrame, column: int) -> int:
    for idx in range(len(df)):
        value = numeric(df.iat[idx, column])
        if pd.isna(value):
            continue
        if 1900 <= value <= 2100 and float(value).is_integer():
            continue
        if value >= 0:
            return idx
    raise ValueError(f"No numeric values in column {column}")


def read_sheet_for_title(path: Path, title_terms: tuple[str, ...]) -> tuple[pd.DataFrame, str]:
    excel = pd.ExcelFile(path)
    for sheet in excel.sheet_names:
        if normalize(sheet) in {"index", "目錄_índice_index", "目录_índice_index"}:
            continue
        df = pd.read_excel(path, sheet_name=sheet, header=None)
        header = " ".join(normalize(v) for v in df.iloc[:12].to_numpy().ravel())
        if all(term.lower() in header for term in title_terms):
            return df, sheet
    raise ValueError(f"No worksheet containing {title_terms!r} in {path.name}")


def parse_visitor(path: Path) -> dict[str, float]:
    df = pd.read_excel(path, sheet_name="1", header=None)
    year, month = map(int, re.search(r"(\d{4})_M(\d{2})", path.name).groups())
    col = month_column(df, year, month)
    total_idx = first_numeric_in_column(df, col)
    result = {"visitor_arrivals": numeric(df.iat[total_idx, col])}
    for key, aliases in MARKET_ALIASES.items():
        result[key] = select_value(df, aliases, col)
    return result


def parse_hotel(path: Path) -> dict[str, float]:
    df, _ = read_sheet_for_title(path, ("occupancy",))
    year, month = map(int, re.search(r"(\d{4})_M(\d{2})", path.name).groups())
    col = month_column(df, year, month)
    total_idx = first_numeric_in_column(df, col)
    result = {"hotel_occupancy_pct": numeric(df.iat[total_idx, col])}
    for key, aliases in STAR_ALIASES.items():
        result[key] = select_value(df, aliases, col)
    return result


def quarter_column(df: pd.DataFrame, year: int, quarter: int) -> int:
    token = f"q{quarter}"
    candidates = []
    for r in range(min(10, len(df))):
        for c in range(df.shape[1]):
            text = normalize(df.iat[r, c])
            if re.search(rf"(^|\s){token}(\s|$|r$)", text):
                candidates.append(c)
    if not candidates:
        raise ValueError(f"Could not find {year}Q{quarter}")
    return max(candidates)


def parse_retail(path: Path) -> dict[str, float]:
    df = pd.read_excel(path, sheet_name="1", header=None)
    match = re.search(r"(\d{4})_Q(\d)", path.name)
    if not match:
        raise ValueError(path.name)
    year, quarter = map(int, match.groups())
    col = quarter_column(df, year, quarter)
    total_idx = total_row(df)
    result = {"retail_sales_mop_mn": numeric(df.iat[total_idx, col])}
    for key, aliases in RETAIL_ALIASES.items():
        result[key] = select_value(df, aliases, col)
    return result


def quarter_label(year: int, quarter: int) -> str:
    return f"{year}Q{quarter}"


def build_panel(manifest: list[dict[str, str]]) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    visitor_monthly = []
    hotel_monthly = []
    for row in manifest:
        if row["series"] == "visitor" and row.get("period"):
            path = RAW / row["filename"]
            year, month = map(int, row["period"].split("-"))
            try:
                visitor_monthly.append({"date": pd.Timestamp(year, month, 1), **parse_visitor(path)})
            except Exception as exc:
                raise RuntimeError(f"Visitor parsing failed for {path.name}") from exc
        elif row["series"] == "hotel" and row.get("period"):
            path = RAW / row["filename"]
            year, month = map(int, row["period"].split("-"))
            try:
                hotel_monthly.append({"date": pd.Timestamp(year, month, 1), **parse_hotel(path)})
            except Exception as exc:
                raise RuntimeError(f"Hotel parsing failed for {path.name}") from exc

    visitor = pd.DataFrame(visitor_monthly).sort_values("date")
    hotel = pd.DataFrame(hotel_monthly).sort_values("date")
    visitor["quarter"] = visitor["date"].dt.year.astype(str) + "Q" + visitor["date"].dt.quarter.astype(str)
    hotel["quarter"] = hotel["date"].dt.year.astype(str) + "Q" + hotel["date"].dt.quarter.astype(str)

    visitor_q = visitor.groupby("quarter").agg(
        visitor_arrivals=("visitor_arrivals", "sum"),
        mainland_china=("mainland_china", "sum"),
        hong_kong=("hong_kong", "sum"),
        taiwan=("taiwan", "sum"),
        south_korea=("south_korea", "sum"),
        philippines=("philippines", "sum"),
        japan=("japan", "sum"),
        usa=("usa", "sum"),
    )
    hotel_q = hotel.groupby("quarter").mean(numeric_only=True)
    hotel_q = hotel_q.drop(columns=["date"], errors="ignore")

    retail_rows = []
    for row in manifest:
        if row["series"] == "retail" and row.get("period"):
            match = re.search(r"(\d{4})Q(\d)", row["period"])
            if not match:
                continue
            year, quarter = map(int, match.groups())
            retail_rows.append({"quarter": quarter_label(year, quarter), **parse_retail(RAW / row["filename"])})
    retail_q = pd.DataFrame(retail_rows).set_index("quarter").sort_index()

    panel = visitor_q.join(hotel_q, how="outer").join(retail_q, how="outer").sort_index()
    core_metrics = ("visitor_arrivals", "hotel_occupancy_pct", "retail_sales_mop_mn")
    for metric in core_metrics:
        baseline = panel.loc[[f"2019Q{q}" for q in range(1, 5)], metric].mean()
        panel[f"{metric}_index"] = panel[metric] / baseline * 100
        panel[f"{metric}_same_quarter_index"] = panel.apply(
            lambda r, m=metric: r[m] / panel.loc[f"2019Q{int(r.name[-1])}", m] * 100,
            axis=1,
        )
    panel.index.name = "quarter"

    for frame in (visitor_q, hotel_q, retail_q):
        for col in frame.columns:
            if col != "visitor_arrivals" and pd.api.types.is_numeric_dtype(frame[col]):
                yearly = frame.loc[frame.index.str.startswith("2019"), col].copy()
                yearly.index = yearly.index.str[-1].astype(int)
                base = yearly.groupby(level=0).mean()
                frame[f"{col}_same_quarter_index"] = [
                    value / base.loc[int(idx[-1])] * 100 for idx, value in frame[col].items()
                ]

    return panel, visitor_q, hotel_q, retail_q


def write_project_files() -> None:
    PROCESSED.mkdir(parents=True, exist_ok=True)
    with SOURCE_MANIFEST.open("r", encoding="utf-8-sig", newline="") as stream:
        manifest = list(csv.DictReader(stream))
    download_sources(manifest)
    panel, visitor_q, hotel_q, retail_q = build_panel(manifest)
    panel.to_csv(PROCESSED / "quarterly_panel.csv", float_format="%.6f")
    visitor_q.to_csv(PROCESSED / "visitor_market_quarterly.csv", float_format="%.3f")
    hotel_q.to_csv(PROCESSED / "hotel_class_quarterly.csv", float_format="%.3f")
    retail_q.to_csv(PROCESSED / "retail_category_quarterly.csv", float_format="%.3f")
    print(f"Wrote {len(panel)} quarters from {len(manifest)} manifest records")
    print(panel.tail(6).to_string())


if __name__ == "__main__":
    try:
        write_project_files()
    except Exception:
        print("Pipeline failed", file=sys.stderr)
        raise
