import pandas as pd
import psycopg2
import json
import hashlib
from psycopg2.extras import execute_values

# ==========================================
# CONFIG
# ==========================================

GOOGLE_SHEET_ID = ""
GID = "0"
CSV_URL = f"https://docs.google.com/spreadsheets/d/{GOOGLE_SHEET_ID}/export?format=csv&gid={GID}"

SOURCE_FILE = "clearinghouse_google_sheet"

DB_CONFIG = {
    "host": "",
    "port": 5432,
    "dbname": "",   # MUST match actual DB
    "user": "",
    "password": ""
}
UNDERGRAD_CODES = {"F", "S", "J", "R", "C", "N", "B", "T", "A"}
GRAD_CODES = {"M", "D", "P", "L", "G"}

UMD_NAME = "UNIVERSITY OF MARYLAND - COLLEGE PARK"

DEGREE_FIELDS = [
    "Graduation Date",
    "Degree Title",
    "Degree Major 1",
    "Degree CIP 1",
    "Degree Major 2",
    "Degree CIP 2",
    "Degree Major 3",
    "Degree CIP 3",
    "Degree Major 4",
    "Degree CIP 4",
    "College Sequence"
]

# ==========================================
# LOAD DATA
# ==========================================

def load_data():
    print("Downloading from Google Sheet...")
    df = pd.read_csv(CSV_URL, low_memory=False)
    df.columns = df.columns.str.strip()
    print("Rows loaded:", len(df))
    return df


# ==========================================
# PART 1 — CLEANUP
# ==========================================

def part1_cleanup(df):
    before = len(df)

    df = df.dropna(axis=1, how='all').copy()

    df["Record Found Y/N"] = (
        df["Record Found Y/N"]
        .astype(str)
        .str.strip()
        .str.upper()
    )

    df = df[df["Record Found Y/N"] == "Y"].copy()

    print(f"After Part 1 cleanup: {len(df)} rows (removed {before - len(df)})")
    return df


# ==========================================
# PART 2 — ADVANCED FILTERING
# ==========================================

def apply_advanced_logic(df):
    before = len(df)

    df = df.copy()

    df["Class Level"] = df["Class Level"].fillna("").astype(str).str.strip().str.upper()
    df["College Sequence"] = pd.to_numeric(df["College Sequence"], errors="coerce")
    df["College Name"] = df["College Name"].astype(str).str.strip().str.upper()

    # Remove Enrollment Status W, D
    if "Enrollment Status" in df.columns:
        df["Enrollment Status"] = (
            df["Enrollment Status"]
            .fillna("")
            .astype(str)
            .str.strip()
            .str.upper()
        )
        df = df[~df["Enrollment Status"].isin({"W", "D"})].copy()

    undergrad_seq_gt1 = (
        df["Class Level"].isin(UNDERGRAD_CODES) &
        (df["College Sequence"] > 1)
    )

    undergrad_seq1_not_umd = (
        df["Class Level"].isin(UNDERGRAD_CODES) &
        (df["College Sequence"] == 1) &
        (df["College Name"] != UMD_NAME)
    )

    grad_rule = (
        df["Class Level"].isin(GRAD_CODES) &
        (df["College Sequence"] >= 1)
    )

    empty_keep = (df["Class Level"] == "")

    remove_empty_umd_seq1 = (
        (df["Class Level"] == "") &
        (df["College Sequence"] == 1) &
        (df["College Name"] == UMD_NAME)
    )

    final_mask = (
        undergrad_seq_gt1 |
        undergrad_seq1_not_umd |
        grad_rule |
        empty_keep
    )

    df = df[final_mask].copy()
    df = df[~remove_empty_umd_seq1].copy()

    print(f"After advanced filtering: {len(df)} rows (removed {before - len(df)})")
    return df


# ==========================================
# PART 3 — DEDUPE + TRUE ROLLUP
# ==========================================

def dedupe_and_rollup(df):
    before = len(df)

    df["Enrollment End"] = pd.to_datetime(df["Enrollment End"], errors="coerce")

    df = df.sort_values(
        by=["Requester Return Field", "Enrollment End"],
        ascending=[True, False]
    )

    def _is_blank(x):
        if pd.isna(x):
            return True
        if isinstance(x, str) and x.strip() == "":
            return True
        return False

    def consolidate(group):
        latest_row = group.iloc[0].copy()

        for field in DEGREE_FIELDS:
            if field not in group.columns:
                continue

            if _is_blank(latest_row.get(field)):
                for v in group[field].tolist():
                    if not _is_blank(v):
                        latest_row[field] = v
                        break

        return latest_row

    df_final = (
        df.groupby("Requester Return Field", group_keys=False)
          .apply(consolidate)
          .reset_index(drop=True)
    )

    print(f"After dedupe + rollup: {len(df_final)} rows (from {before})")
    return df_final


# ==========================================
# HASH GENERATION
# ==========================================

def generate_hash(student_key, payload_json):
    raw = f"{student_key}-{payload_json}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


# ==========================================
# UPSERT INTO DATABASE
# ==========================================

def upsert_into_postgres(df):

    conn = psycopg2.connect(**DB_CONFIG)
    cursor = conn.cursor()

    records = []

    for _, row in df.iterrows():
        student_key = str(row["Requester Return Field"]).strip()

        # Convert NaN → None
        clean_row = row.where(pd.notnull(row), None).to_dict()

        # Convert Timestamp → ISO string
        for k, v in clean_row.items():
            if isinstance(v, pd.Timestamp):
                clean_row[k] = v.isoformat()

        payload_json = json.dumps(clean_row)

        record_key = generate_hash(student_key, payload_json)

        records.append((
            student_key,
            record_key,
            payload_json,
            SOURCE_FILE
        ))

    insert_query = """
        INSERT INTO src.src_clearinghouse_record
        (student_key, record_key, payload, source_file, ingested_at)
        VALUES %s
        ON CONFLICT (record_key)
        DO UPDATE SET
            payload = EXCLUDED.payload,
            source_file = EXCLUDED.source_file,
            ingested_at = NOW();
    """

    execute_values(
        cursor,
        insert_query,
        records,
        template="(%s, %s, %s::jsonb, %s, NOW())"
    )

    conn.commit()
    cursor.close()
    conn.close()

    print(f"Upserted {len(records)} records into src.src_clearinghouse_record.")


# ==========================================
# MAIN
# ==========================================

def main():
    df = load_data()
    df = part1_cleanup(df)
    df = apply_advanced_logic(df)
    df = dedupe_and_rollup(df)

    upsert_into_postgres(df)


if __name__ == "__main__":
    main()
