"""
permit_etl.py
=============

ETL pipeline for public building-permit data.

Reads CSV or Excel files from one or more sources, normalizes the columns into
a consistent target schema, cleans common fields (addresses, dates, costs),
preserves any unmapped source columns as JSON in `leftover_data`, and writes
the result to a clean CSV (and optionally to Postgres/Supabase).

Usage:
    # Single source, default mapping
    python permit_etl.py --input permits_la.csv --output clean_permits.csv

    # Multiple sources merged into one output
    python permit_etl.py --input permits_la.csv permits_sf.xlsx --output clean_permits.csv

    # Custom column mapping (when source headers don't match defaults)
    python permit_etl.py --input weird_source.csv --output out.csv --mapping mapping.json

    # With source_url column for traceability
    python permit_etl.py --input permits_la.csv --output out.csv --source_url "https://city.la/permits"
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path
from typing import Any

import pandas as pd


# --------------------------------------------------------------------------
# Target schema
# --------------------------------------------------------------------------

TARGET_SCHEMA = [
    "permit_number",
    "street_address",
    "city",
    "state",
    "zip",
    "contractor_name",
    "work_category",
    "record_type",
    "permit_issue_date",
    "estimate_cost",
    "record_status",
    "source_url",
    "bed",
    "bath",
    "sqft",
    "leftover_data",
    "description",
]

# Default fuzzy mapping (lowercase) — extended per project
DEFAULT_MAPPING_HINTS = {
    "permit_number":     ["permit_number", "permitnumber", "permit#", "permit_id", "permit no", "permit-no", "case_number"],
    "street_address":    ["street_address", "address", "site_address", "property_address", "addr", "site address"],
    "city":              ["city", "municipality", "town"],
    "state":             ["state", "province", "region"],
    "zip":               ["zip", "zipcode", "postal_code", "postal"],
    "contractor_name":   ["contractor_name", "contractor", "applicant", "applicant_name", "company"],
    "work_category":     ["work_category", "category", "work_class", "permit_category", "type_of_work"],
    "record_type":       ["record_type", "type", "permit_type"],
    "permit_issue_date": ["permit_issue_date", "issue_date", "issued_date", "issuedate", "date_issued"],
    "estimate_cost":     ["estimate_cost", "estimated_cost", "estimate", "valuation", "cost", "job_value"],
    "record_status":     ["record_status", "status", "permit_status", "state"],
    "source_url":        ["source_url", "url", "link", "permit_url"],
    "bed":               ["bed", "beds", "bedrooms", "num_bedrooms"],
    "bath":              ["bath", "baths", "bathrooms", "num_bathrooms"],
    "sqft":              ["sqft", "square_feet", "squarefeet", "sq_ft", "floor_area"],
    "description":       ["description", "desc", "work_description", "scope"],
}


# --------------------------------------------------------------------------
# Cleaning helpers
# --------------------------------------------------------------------------

def clean_text(v: Any) -> str:
    if v is None or (isinstance(v, float) and pd.isna(v)):
        return ""
    return re.sub(r"\s+", " ", str(v)).strip()


def clean_cost(v: Any) -> str:
    """Normalize cost values like '$1,234.50' or '1234' -> '1234.50'."""
    if v is None or (isinstance(v, float) and pd.isna(v)):
        return ""
    s = re.sub(r"[^\d.\-]", "", str(v))
    if s in ("", ".", "-"):
        return ""
    try:
        return f"{float(s):.2f}"
    except ValueError:
        return ""


def clean_date(v: Any) -> str:
    """Best-effort date normalization to YYYY-MM-DD."""
    if v is None or (isinstance(v, float) and pd.isna(v)):
        return ""
    try:
        return pd.to_datetime(v, errors="coerce").strftime("%Y-%m-%d")
    except Exception:
        return ""


def clean_zip(v: Any) -> str:
    if v is None or (isinstance(v, float) and pd.isna(v)):
        return ""
    s = re.sub(r"[^\d-]", "", str(v))
    return s[:10]


CLEANERS = {
    "estimate_cost": clean_cost,
    "permit_issue_date": clean_date,
    "zip": clean_zip,
}


# --------------------------------------------------------------------------
# Mapping
# --------------------------------------------------------------------------

def _norm_col(s: str) -> str:
    """Normalize a header for fuzzy matching: lowercase, collapse spaces/underscores/hyphens."""
    return re.sub(r"[\s_\-]+", "", str(s).lower().strip())


def build_mapping(source_columns: list[str], custom_mapping: dict | None = None) -> dict:
    """
    Return a {target_field: source_column} mapping.
    Uses custom mapping if provided; otherwise fuzzy-matches default hints.
    """
    lookup = {_norm_col(c): c for c in source_columns}
    mapping: dict[str, str] = {}

    if custom_mapping:
        for target, source in custom_mapping.items():
            if source in source_columns:
                mapping[target] = source
            elif source and _norm_col(source) in lookup:
                mapping[target] = lookup[_norm_col(source)]
        return mapping

    for target, hints in DEFAULT_MAPPING_HINTS.items():
        for h in hints:
            nh = _norm_col(h)
            if nh in lookup:
                mapping[target] = lookup[nh]
                break
    return mapping


# --------------------------------------------------------------------------
# Core
# --------------------------------------------------------------------------

def load_one(path: str) -> pd.DataFrame:
    p = Path(path)
    if not p.exists():
        print(f"ERROR: file not found: {path}", file=sys.stderr)
        sys.exit(2)
    ext = p.suffix.lower()
    if ext in {".csv", ".tsv", ".txt"}:
        sep = "\t" if ext == ".tsv" else ","
        return pd.read_csv(p, dtype=str, keep_default_na=False, sep=sep)
    if ext in {".xlsx", ".xls"}:
        return pd.read_excel(p, dtype=str, keep_default_na=False)
    print(f"ERROR: unsupported extension {ext}", file=sys.stderr)
    sys.exit(2)


def transform(df: pd.DataFrame, mapping: dict, default_source_url: str = "") -> pd.DataFrame:
    out_rows = []
    mapped_cols = set(mapping.values())

    for _, row in df.iterrows():
        record: dict[str, str] = {f: "" for f in TARGET_SCHEMA}
        leftover: dict[str, str] = {}

        for target, source in mapping.items():
            raw = row.get(source, "")
            cleaner = CLEANERS.get(target, clean_text)
            record[target] = cleaner(raw)

        # Fill any unmapped source columns into leftover_data
        for col in df.columns:
            if col not in mapped_cols:
                val = clean_text(row.get(col))
                if val:
                    leftover[col] = val

        record["leftover_data"] = json.dumps(leftover, ensure_ascii=False) if leftover else ""

        if not record["source_url"] and default_source_url:
            record["source_url"] = default_source_url

        out_rows.append(record)

    return pd.DataFrame(out_rows, columns=TARGET_SCHEMA)


def run(inputs: list[str], output: str, mapping_file: str | None, source_url: str) -> None:
    custom = None
    if mapping_file:
        with open(mapping_file, "r", encoding="utf-8") as f:
            custom = json.load(f)

    all_rows: list[pd.DataFrame] = []
    for p in inputs:
        print(f"Loading {p}")
        df = load_one(p)
        print(f"  {len(df)} rows, columns: {list(df.columns)}")
        mapping = build_mapping(list(df.columns), custom)
        unmapped_targets = [t for t in TARGET_SCHEMA if t not in mapping and t != "leftover_data"]
        if unmapped_targets:
            print(f"  Unmapped target fields (will be empty): {unmapped_targets}")
        print(f"  Mapping applied: {mapping}")
        clean = transform(df, mapping, default_source_url=source_url)
        all_rows.append(clean)
        print(f"  -> {len(clean)} rows normalized")
        print()

    final = pd.concat(all_rows, ignore_index=True) if all_rows else pd.DataFrame(columns=TARGET_SCHEMA)
    final.to_csv(output, index=False)
    print(f"Wrote {len(final)} rows to {output}")
    print(f"Schema: {list(final.columns)}")


def main():
    parser = argparse.ArgumentParser(description="Normalize public permit data into a consistent schema.")
    parser.add_argument("--input", required=True, nargs="+", help="One or more source CSV/XLSX files")
    parser.add_argument("--output", required=True, help="Output CSV path")
    parser.add_argument("--mapping", default=None, help="Optional JSON file mapping target -> source column")
    parser.add_argument("--source_url", default="", help="Optional default source URL applied when source row has none")
    args = parser.parse_args()
    run(args.input, args.output, args.mapping, args.source_url)


if __name__ == "__main__":
    main()
