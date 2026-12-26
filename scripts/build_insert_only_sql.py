#!/usr/bin/env python3
"""
Build insert-only SQL for new LCA rows.

Reads a parsed CSV, skips CASE_NUMBER values already present in the live DB
(or a provided case-number list), applies existing OpenRefine maps to the new
rows only, and writes chunked INSERT files. Does not UPDATE or DELETE existing
h1b_wages rows.
"""

from __future__ import annotations

import argparse
import csv
import os
import re
import sys
import uuid

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
if SCRIPT_DIR not in sys.path:
    sys.path.insert(0, SCRIPT_DIR)

from wage_parse import parse_wage_float

PROJECT_DIR = os.path.dirname(SCRIPT_DIR)

CSV_COLUMNS = [
    "CASE_NUMBER", "JOB_TITLE", "SOC_CODE", "SOC_TITLE",
    "BEGIN_DATE", "END_DATE",
    "EMPLOYER_NAME", "EMPLOYER_ADDRESS1", "EMPLOYER_ADDRESS2",
    "EMPLOYER_CITY", "EMPLOYER_STATE", "EMPLOYER_POSTAL_CODE", "EMPLOYER_COUNTRY",
    "WORKSITE_ADDRESS1", "WORKSITE_ADDRESS2", "WORKSITE_CITY", "WORKSITE_COUNTY",
    "WORKSITE_STATE", "WORKSITE_POSTAL_CODE",
    "WAGE_RATE_OF_PAY_FROM", "WAGE_RATE_OF_PAY_TO", "PREVAILING_WAGE", "PW_WAGE_LEVEL",
]

DB_COLUMNS = [
    "case_number", "job_title", "soc_code", "soc_title",
    "begin_date", "end_date",
    "employer_name", "employer_address1", "employer_address2",
    "employer_city", "employer_state", "employer_postal_code", "employer_country",
    "worksite_address1", "worksite_address2", "worksite_city", "worksite_county",
    "worksite_state", "worksite_postal_code",
    "wage_rate_of_pay_from", "wage_rate_of_pay_to", "prevailing_wage", "pw_wage_level",
]

FLOAT_COLUMNS = {"WAGE_RATE_OF_PAY_FROM", "WAGE_RATE_OF_PAY_TO", "PREVAILING_WAGE"}
UPDATE_RE = re.compile(
    r"UPDATE\s+h1b_wages\s+SET\s+(employer_name|job_title)\s*=\s*'((?:[^']|'')*)'\s+"
    r"WHERE\s+\1\s*=\s*'((?:[^']|'')*)'\s*;",
    re.IGNORECASE,
)


def sql_escape(value):
    if value is None:
        return "NULL"
    v = value.strip()
    if not v:
        return "NULL"
    return "'" + v.replace("'", "''") + "'"


def format_value(csv_col, raw_value):
    if csv_col in FLOAT_COLUMNS:
        n = parse_wage_float(raw_value)
        if n is None:
            return "NULL"
        return str(n)
    return sql_escape(raw_value)


def unescape_sql_string(value: str) -> str:
    return value.replace("''", "'")


def load_openrefine_maps():
    employer_map = {}
    job_map = {}
    files = (
        os.path.join(SCRIPT_DIR, "openrefine_employer_name_updates.sql"),
        os.path.join(SCRIPT_DIR, "openrefine_job_title_updates.sql"),
    )
    for path in files:
        if not os.path.isfile(path):
            continue
        with open(path, encoding="utf-8") as f:
            for line in f:
                m = UPDATE_RE.search(line)
                if not m:
                    continue
                field, canonical, variant = m.group(1).lower(), m.group(2), m.group(3)
                canonical = unescape_sql_string(canonical)
                variant = unescape_sql_string(variant)
                if field == "employer_name":
                    employer_map[variant] = canonical
                else:
                    job_map[variant] = canonical
    return employer_map, job_map


def load_existing_cases(path: str) -> set[str]:
    cases = set()
    with open(path, encoding="utf-8") as f:
        for line in f:
            case = line.strip()
            if case:
                cases.add(case)
    return cases


def main() -> int:
    parser = argparse.ArgumentParser(description="Build insert-only SQL for new h1b_wages rows.")
    parser.add_argument("--csv", required=True, help="Parsed CSV of candidate new rows")
    parser.add_argument("--existing-cases", required=True, help="File with one existing case_number per line")
    parser.add_argument("--out-dir", default=os.path.join(PROJECT_DIR, "exports", "insert_fy2026_q2_q4"))
    parser.add_argument("--chunk-size", type=int, default=4000)
    args = parser.parse_args()

    csv_path = args.csv if os.path.isabs(args.csv) else os.path.join(PROJECT_DIR, args.csv)
    existing_path = (
        args.existing_cases
        if os.path.isabs(args.existing_cases)
        else os.path.join(PROJECT_DIR, args.existing_cases)
    )
    out_dir = args.out_dir if os.path.isabs(args.out_dir) else os.path.join(PROJECT_DIR, args.out_dir)

    if not os.path.isfile(csv_path):
        print(f"Missing CSV: {csv_path}", file=sys.stderr)
        return 1
    if not os.path.isfile(existing_path):
        print(f"Missing existing case list: {existing_path}", file=sys.stderr)
        return 1

    existing = load_existing_cases(existing_path)
    employer_map, job_map = load_openrefine_maps()
    os.makedirs(out_dir, exist_ok=True)

    cols_str = "id, " + ", ".join(DB_COLUMNS)
    kept = 0
    skipped_existing = 0
    skipped_dup_in_csv = 0
    remapped_employer = 0
    remapped_job = 0
    seen_new = set()
    chunk_idx = 0
    chunk_rows = 0
    chunk_file = None
    chunk_paths = []

    def open_chunk():
        nonlocal chunk_idx, chunk_rows, chunk_file
        if chunk_file:
            chunk_file.close()
        chunk_idx += 1
        chunk_rows = 0
        path = os.path.join(out_dir, f"insert_{chunk_idx:04d}.sql")
        chunk_paths.append(path)
        chunk_file = open(path, "w", encoding="utf-8")
        return chunk_file

    open_chunk()

    with open(csv_path, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            case = (row.get("CASE_NUMBER") or "").strip()
            if not case:
                continue
            if case in existing:
                skipped_existing += 1
                continue
            if case in seen_new:
                skipped_dup_in_csv += 1
                continue
            seen_new.add(case)

            employer = (row.get("EMPLOYER_NAME") or "").strip()
            job = (row.get("JOB_TITLE") or "").strip()
            if employer in employer_map:
                row["EMPLOYER_NAME"] = employer_map[employer]
                remapped_employer += 1
            if job in job_map:
                row["JOB_TITLE"] = job_map[job]
                remapped_job += 1

            if chunk_rows >= args.chunk_size:
                open_chunk()

            row_id = sql_escape(str(uuid.uuid4()))
            values = ", ".join(format_value(col, row.get(col, "")) for col in CSV_COLUMNS)
            chunk_file.write(f"INSERT INTO h1b_wages ({cols_str}) VALUES ({row_id}, {values});\n")
            chunk_rows += 1
            kept += 1

    if chunk_file:
        chunk_file.close()

    manifest = os.path.join(out_dir, "manifest.txt")
    with open(manifest, "w", encoding="utf-8") as f:
        f.write(f"kept={kept}\n")
        f.write(f"skipped_existing={skipped_existing}\n")
        f.write(f"skipped_dup_in_csv={skipped_dup_in_csv}\n")
        f.write(f"remapped_employer={remapped_employer}\n")
        f.write(f"remapped_job={remapped_job}\n")
        f.write(f"chunks={len(chunk_paths)}\n")
        for path in chunk_paths:
            f.write(os.path.basename(path) + "\n")

    print(f"Existing cases loaded: {len(existing):,}")
    print(f"Insert rows: {kept:,}")
    print(f"Skipped existing case_number: {skipped_existing:,}")
    print(f"Skipped duplicate case_number in CSV: {skipped_dup_in_csv:,}")
    print(f"OpenRefine employer remaps on new rows: {remapped_employer:,}")
    print(f"OpenRefine job remaps on new rows: {remapped_job:,}")
    print(f"SQL chunks: {len(chunk_paths)} in {out_dir}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
