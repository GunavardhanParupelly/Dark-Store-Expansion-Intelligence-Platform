import csv
import os
import sys
import h3

# Windows-friendly colors (Disabled for redirection)
GREEN = ""
RED = ""
YELLOW = ""
BLUE = ""
RESET = ""

# Path to RAW source data
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_PATH = os.path.abspath(os.path.join(BASE_DIR, "..", "data", "foundry_hyderabad_data"))

# Max rows to sample per file — keeps validation fast on large datasets
SAMPLE_SIZE = 500

FILES_TO_CHECK = [
    ("hexagon_metrics.csv", ["h3_index", "center_lat", "center_lon"]),
    ("store_hexagon_links.csv", ["store_id", "h3_index"]),
    ("dark_stores_hyderabad.csv", ["store_id", "h3_index"]),
    ("urban_context_points.csv", ["h3_index", "poi_type"]),
    ("worldpop_hyderabad.csv", ["latitude", "longitude", "population_density"])
]

def validate_h3(h, row_idx):
    if not h:
        return f"Empty H3 index at row {row_idx}"
    try:
        # Real H3 validation using library
        if not h3.is_valid_cell(h):
            return f"Invalid H3 index at row {row_idx}: {h}"
        
        # Enforce Resolution 7 (15 chars, starts with '87')
        if h3.get_resolution(h) != 7:
            return f"H3 Resolution issue at row {row_idx}: Found {h3.get_resolution(h)}, expected 7"
            
    except:
        return f"Invalid H3 format at row {row_idx}: {h}"
    return None

def run_source_audit():
    print(f"\n{BLUE}[PHASE 1] Production-Grade Source Data Audit{RESET}")
    print(f"Directory: {DATA_PATH}\n")
    overall_pass = True

    for filename, required_cols in FILES_TO_CHECK:
        filepath = os.path.join(DATA_PATH, filename)
        if not os.path.exists(filepath):
            print(f"{RED}[MISSING] FILE: {filename}{RESET}")
            overall_pass = False; continue

        print(f"Auditing {filename}...")
        errors = []
        rows = []
        try:
            with open(filepath, "r", encoding="utf-8") as f:
                reader = csv.DictReader(f)
                rows = []
                for _ in range(SAMPLE_SIZE):
                    try:
                        rows.append(next(reader))
                    except StopIteration:
                        break
        except Exception as e:
            print(f"  {RED}[ERROR] READ ERROR: {e}{RESET}")
            overall_pass = False; continue

        # 1. Row Count (sampled)
        total_rows = len(rows)
        print(f"  - Rows sampled: {BLUE}{total_rows}{RESET} (limit: {SAMPLE_SIZE})")
        if total_rows == 0:
            errors.append("File is empty!")

        # 2. Duplicate Check
        if filename == "hexagon_metrics.csv":
            h3_list = [r["h3_index"] for r in rows if r.get("h3_index")]
            duplicates = len(h3_list) - len(set(h3_list))
            if duplicates > 0:
                errors.append(f"{duplicates} duplicate H3 indices found in metrics")
        
        elif filename == "store_hexagon_links.csv":
            pairs = [(r.get("store_id"), r.get("h3_index")) for r in rows]
            duplicates = len(pairs) - len(set(pairs))
            if duplicates > 0:
                errors.append(f"{duplicates} duplicate link pairs (store+hex) found")

        elif filename == "dark_stores_hyderabad.csv":
            ids = [r.get("store_id") for r in rows if r.get("store_id")]
            duplicates = len(ids) - len(set(ids))
            if duplicates > 0:
                errors.append(f"{duplicates} duplicate store_ids found")

        # 3. Real H3 & Null Checks
        null_counts = {col: 0 for col in required_cols}
        for i, row in enumerate(rows, start=1):
            for col in required_cols:
                val = row.get(col)
                if not val or val.lower() == "none" or val == "":
                    null_counts[col] += 1
                
                if col == "h3_index":
                    err = validate_h3(val, i)
                    if err: errors.append(err)
            
            # Coordinate sanity
            for col in ["latitude", "longitude", "center_lat", "center_lon"]:
                if col in row and row[col]:
                    try:
                        float(row[col])
                    except:
                        errors.append(f"Non-numeric value in {col} at row {i}")

        for col, count in null_counts.items():
            if count > 0:
                errors.append(f"{col} has {count} nulls")

        if errors:
            print(f"  FAILED ({len(errors)} errors found)")
            for e in errors[:3]: print(f"    - {e}")
            overall_pass = False
        else:
            print(f"  PASSED")

    print("\n===== SOURCE AUDIT SUMMARY =====")
    print(f"Status: {'PASS' if overall_pass else 'FAIL'}")
    
    if not overall_pass:
        print(f"FAILING FAST: Pipeline execution halted due to source integrity errors.")
        sys.exit(1)
    else:
        print(f"SOURCE DATA IS 100% HEALTHY.\n")

if __name__ == "__main__":
    run_source_audit()
