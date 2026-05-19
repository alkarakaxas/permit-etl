# Permit ETL

A reusable Python script that turns messy public building-permit data into a
clean, consistent schema you can drop straight into a database.

Designed for the recurring monthly ETL pattern: every month new CSV/Excel
exports come in from different cities, with different column names, formatting
quirks, and stray fields — and you want one clean file at the end.

## What it does

For every source file you pass in, the script:

1. Loads CSV or Excel.
2. Auto-detects which source columns map to your target schema using a fuzzy
   header match (handles `PERMIT#`, `permit_number`, `Permit Number`, `case_number`, etc.).
3. Normalizes the messy parts:
   - **Dates** -> `YYYY-MM-DD`
   - **Costs** -> stripped of `$` / `,` -> plain decimal (`"$45,000.00"` -> `45000.00`)
   - **ZIP codes** -> digits/dashes only, capped at 10 chars
   - **Text** -> whitespace collapsed and trimmed
4. Stores any source columns that don't map into a JSON blob in `leftover_data`,
   so no data is silently dropped.
5. Writes everything to a single output CSV in the target schema.

If you pass several sources, they're merged into one output file.

## Target schema

```
permit_number, street_address, city, state, zip,
contractor_name, work_category, record_type, permit_issue_date, estimate_cost,
record_status, source_url, bed, bath, sqft, leftover_data, description
```

## Install

```bash
pip install pandas openpyxl
```

`openpyxl` is needed only if your sources include `.xlsx` files.

## Usage

```bash
# Single source, default fuzzy mapping
python permit_etl.py --input permits_la.csv --output clean_permits.csv

# Merge multiple sources into one output
python permit_etl.py \
  --input permits_la.csv permits_sf.xlsx permits_nyc.csv \
  --output clean_permits.csv

# Custom mapping when the defaults don't catch your column names
python permit_etl.py \
  --input weird_source.csv \
  --output out.csv \
  --mapping mapping.json

# Tag every row with a default source_url (handy when the source doesn't have one)
python permit_etl.py \
  --input permits_la.csv \
  --output out.csv \
  --source_url "https://data.lacity.org/Permits"
```

### Custom mapping file

If the script's fuzzy matching misses a column, override it with a JSON file
mapping target field -> source column name:

```json
{
  "permit_number": "Custom Permit ID",
  "estimate_cost": "Valor Estimado",
  "bed": "Total Bedrooms"
}
```

Any target fields not listed fall back to the default fuzzy match.

## Re-running monthly

The intended workflow:

1. Save the new month's exports into a folder.
2. Run the same command (point `--input` at the new files).
3. Pipe the output CSV into your database via your existing import tool, or
   extend the script with a `--postgres` flag if you'd like direct loading.

The script is deterministic — same inputs always produce the same output, so
it's safe to schedule via cron / GitHub Actions / Airflow.

## Example run

Tested on a mix of two cities with completely different headers:

```
LA columns: PERMIT#, Address, STATE, Valuation, Issue Date, Floor Area, ...
SF columns: case_number, site_address, province, estimated_cost, date_issued, square_feet, ...
```

Both fully mapped to the same target schema, dates normalized to `2024-03-22`,
costs cleaned to `1200000.00`, and the LA inspector_notes column preserved in
`leftover_data` as JSON.

## Notes

- Source files are never modified — only the output is written.
- All target fields are strings in the CSV. The script doesn't enforce types
  beyond cleaning, so the downstream database can apply its own constraints.
- `leftover_data` is the safety net: if you later realize you needed a column
  that wasn't mapped, you can extract it from there without re-running.
- Performance: ~50k rows process in well under 5 seconds.
