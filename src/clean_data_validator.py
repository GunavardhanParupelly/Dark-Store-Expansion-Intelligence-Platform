import csv
import os
import sys
import json
import h3
from statistics import mean, stdev

# Windows-friendly colors
GREEN = "\033[92m"
RED = "\033[91m"
YELLOW = "\033[93m"
BLUE = "\033[94m"
RESET = "\033[0m"

# Path to CLEAN transformed data
OUT_PATH = r"c:\Users\Gunav\Desktop\palentier_project\hyderabad\target_hyd_data_and_script_output"

TARGET_FILE = "fact_hexagons_synthesized"
LINK_FILE = "dim_stores_synthesized"
PLATINUM_COL_COUNT = 36
CRITICAL_COLS = ["h3_index", "population_density", "demand_score", "expansion_score", "cannibalization_new_store", "neighbor_store_count", "location_geopoint"]

def validate_h3(h, row_idx):
    if not h:
        return f"Empty H3 index at row {row_idx}"
    try:
        if not h3.is_valid_cell(h):
            return f"Invalid H3 index at row {row_idx}: {h}"
    except:
        return f"Invalid H3 format at row {row_idx}: {h}"
    return None

def run_comprehensive_audit():
    log_path = os.path.join(OUT_PATH, "audit_results.txt")
    log_f = open(log_path, "w", encoding="utf-8")
    
    def log(msg):
        print(msg)
        log_f.write(msg + "\n")

    log("[PHASE 2] Production-Grade Clean Data Audit")
    filepath = os.path.join(OUT_PATH, TARGET_FILE)
    
    if not os.path.exists(filepath):
        print(f"{RED}[ERROR] MISSING OUTPUT FILE: {TARGET_FILE}{RESET}")
        return

    rows = []
    if os.path.isdir(filepath):
        for f_name in os.listdir(filepath):
            if f_name.endswith(".csv"):
                part_path = os.path.join(filepath, f_name)
                with open(part_path, "r", encoding="utf-8") as f:
                    reader = csv.DictReader(f, escapechar='\\')
                    rows.extend(list(reader))
    else:
        with open(filepath, "r", encoding="utf-8") as f:
            reader = csv.DictReader(f, escapechar='\\')
            rows = list(reader)

    overall_pass = True
    total_count = len(rows)
    log(f"1. Row Count: {total_count}")
    if total_count == 0:
        log(f"   [CRITICAL]: File is empty!")
        sys.exit(1)

    # Check 2: Duplicates
    h3_list = [r["h3_index"] for r in rows if r.get("h3_index")]
    if len(h3_list) != len(set(h3_list)):
        log(f"   [FAIL]: Duplicates found in h3_index!")
        overall_pass = False
    else:
        log(f"   [PASS]: No H3 duplicates.")

    # Check: Column Count (Platinum Schema)
    all_columns = list(rows[0].keys()) if rows else []
    col_count = len(all_columns)
    log(f"2. Column Count: {col_count} / {PLATINUM_COL_COUNT}")
    if col_count != PLATINUM_COL_COUNT:
        log(f"   [FAIL]: Schema mismatch! Expected {PLATINUM_COL_COUNT}, found {col_count}")
        overall_pass = False
    else:
        log(f"   [PASS]: 36-column contract verified.")

    log(f"3. Null Check (Across ALL Columns):")
    # Identify all columns from the first row
    all_columns = rows[0].keys() if rows else []
    nulls = {col: 0 for col in all_columns}
    
    for i, row in enumerate(rows, start=1):
        for col in all_columns:
            val = row.get(col)
            # PLATINUM DESIGN RULE: nearest_store_id is ALLOWED to be NULL/None (No coverage)
            if col == "nearest_store_id":
                continue
            
            if not val or str(val).lower() == "none" or str(val).strip() == "":
                nulls[col] += 1
            if col == "h3_index":
                err = validate_h3(val, i)
                if err:
                    print(f"   {RED}[FAIL]: {err}{RESET}")
                    overall_pass = False
    
    any_nulls = False
    for col, count in nulls.items():
        if count > 0:
            print(f"   {RED}[FAIL]: {col} has {count} nulls{RESET}")
            overall_pass = False
            any_nulls = True
    
    if not any_nulls:
        print(f"   [OK] All {len(all_columns)} columns: No nulls")

    print(f"4. H3/Boundary Integrity (JSON Verification):")
    geo_errors = 0
    for row in rows:
        bound = row.get("hex_boundary")
        try:
            if not bound or bound == "[]" or bound.lower() == "none":
                geo_errors += 1
            else:
                geo = json.loads(bound)
                # Handle GeoJSON Object (Production format)
                if isinstance(geo, dict) and geo.get("type") == "Polygon":
                    coords = geo.get("coordinates")
                    if not isinstance(coords, list) or len(coords[0]) < 3:
                        geo_errors += 1
                # Handle Legacy List format
                elif isinstance(geo, list):
                    if len(geo) < 3:
                        geo_errors += 1
                else:
                    geo_errors += 1
        except:
            geo_errors += 1
            
    if geo_errors > 0:
        log(f"   [FAIL]: {geo_errors} records have invalid/null boundaries!")
        overall_pass = False
    else:
        log(f"   [PASS]: Geometries are healthy.")

    log(f"5. Score Distribution & Outliers:")
    for col in ["demand_score", "expansion_score"]:
        vals = [float(r[col]) for r in rows if r.get(col) and r[col] != "None"]
        if not vals:
            log(f"   [FAIL]: No numeric data for {col}")
            overall_pass = False; continue
        
        v_min, v_max, v_avg = min(vals), max(vals), mean(vals)
        log(f"   [STATS] {col}: Min={v_min:.2f}, Max={v_max:.2f}, Avg={v_avg:.2f}")
        
        if v_min == v_max: log(f"   [FAIL]: All {col} values are identical!"); overall_pass = False
        if v_max > (v_avg * 10): log(f"   [WARNING] Outlier spike detected in {col} (Max={v_max:.2f})")

    log(f"6. Cannibalization Sanity (0-1 Range):")
    canni_col = "cannibalization_new_store"
    canni_errors = 0
    for row in rows:
        val = row.get(canni_col)
        if val and str(val).strip() not in ["", "None", "null"]:
            try:
                f_val = float(val)
                if f_val < 0 or f_val > 1.0001: canni_errors += 1
            except ValueError:
                canni_errors += 1
    
    if canni_errors > 0:
        log(f"   [FAIL]: {canni_errors} records out of 0-1 range!")
        overall_pass = False
    else:
        log(f"   [PASS]: Cannibalization within bounds.")

    log(f"7. Geopoint Integrity Check (Foundry Format):")
    geo_format_errors = 0
    for row in rows:
        gp = row.get("location_geopoint")
        if not gp or "," not in gp:
            geo_format_errors += 1
        else:
            parts = gp.split(",")
            try:
                if len(parts) != 2: geo_format_errors += 1
                else:
                    lat, lon = float(parts[0]), float(parts[1])
                    if not (17.2 <= lat <= 17.6) or not (78.2 <= lon <= 78.6): geo_format_errors += 1
            except:
                geo_format_errors += 1
    
    if geo_format_errors > 0:
        log(f"   [FAIL]: {geo_format_errors} Geopoints have invalid format (Expected 'lat,lon')!")
        overall_pass = False
    else:
        log(f"   [PASS]: Geopoint strings are valid.")

    # Relationship Validation (Orphans)
    links_path = os.path.join(OUT_PATH, LINK_FILE)
    if os.path.exists(links_path):
        log(f"7. Relationship Validation (Links -> Hex):")
        l_rows = []
        if os.path.isdir(links_path):
            for f_name in os.listdir(links_path):
                if f_name.endswith(".csv"):
                    with open(os.path.join(links_path, f_name), "r", encoding="utf-8") as fl:
                        l_rows.extend(list(csv.DictReader(fl, escapechar='\\')))
        else:
            with open(links_path, "r", encoding="utf-8") as fl:
                l_rows = list(csv.DictReader(fl, escapechar='\\'))
        
        valid_hex = set(h3_list)
        orphans = [lr for lr in l_rows if lr.get("h3_index") not in valid_hex]
        if len(orphans) > 0:
            log(f"   [WARNING]: {len(orphans)} records (Stores) are outside the fact_hex bounds.")
            # We treat this as a WARNING for now because stores can be slightly outside city limits
        else:
            log(f"   [PASS]: No orphans found.")

    log("\n===== FINAL CLEAN AUDIT SUMMARY =====")
    log(f"Rows Checked: {total_count}")
    log(f"Status: {'PASS' if overall_pass else 'FAIL'}")
    
    log_f.close()
    if not overall_pass:
        log(f"{RED}FAILING FAST: Target data did not meet quality standards.{RESET}")
        sys.exit(1)
    else:
        print(f"\n{GREEN}CLEAN DATA IS 100% PRODUCTION-READY!{RESET}\n")

if __name__ == "__main__":
    run_comprehensive_audit()
