# %%

from pathlib import Path
from io import StringIO
from datetime import date
import tempfile
import csv
import requests
import pandas as pd
from tqdm import tqdm



# %%

UNIQUE_DIR  = Path("/home/yasmeen/Geocoder/unique_addresses")
GEOCODE_DIR = Path("/home/yasmeen/Geocoder/geocoded_addresses")
GEOCODE_DIR.mkdir(parents=True, exist_ok=True)


# %%


# Geocode one file OR all files
STEM = "reveal-gc-2023-7"   # <-- set to the file stem you want to geocode (no extension)
AUTO_DISCOVER = False # <-- set to True to geocode all files in the unique addresses directory

BATCH_SIZE = 10_000
CENSUS_URL = "https://geocoding.geo.census.gov/geocoder/locations/addressbatch"
CENSUS_PARAMS = {"benchmark": "Public_AR_Current", "vintage": "Current_Current"}


# Normalize raw Census "Match" to precision buckets you use downstream
MATCH_TO_PRECISION = {
    "Exact": "exact",
    "Match/Exact": "exact",
    "Non_Exact": "interpolated",
    "Non-Exact": "interpolated",
    "Range-Interpolation": "interpolated",
    "Address Range": "interpolated",
    "Zip+4 Centroid": "centroid",
    "Zip Centroid": "centroid",
    "Tie": "ambiguous",
    "Ambiguous": "ambiguous",
    "No_Match": "no_match",
    "No Match": "no_match",
}





# %%

def _build_request_table(df: pd.DataFrame) -> pd.DataFrame:
    """
    Create the CSV shape Census expects (no header):
      id,address,city,state,zip
    """
    need = ["address_hash", "SITE_ADDRS", "SITE_CITY", "SITE_STATE", "SITE_ZIP"]
    missing = [c for c in need if c not in df.columns]
    if missing:
        raise ValueError(f"Missing required columns in input parquet: {missing}")
    return pd.DataFrame({
        "id": df["address_hash"].astype(str),
        "address": df["SITE_ADDRS"].astype(str),
        "city": df["SITE_CITY"].astype(str),
        "state": df["SITE_STATE"].astype(str),
        "zip": df["SITE_ZIP"].astype(str),
    })

def _save_batch_csv(batch_df: pd.DataFrame, path: Path) -> None:
    """Save one batch to CSV (no header) for Census /addressbatch."""
    batch_df.to_csv(path, index=False, header=False, quoting=csv.QUOTE_MINIMAL)

def _post_batch_file(batch_csv_path: Path) -> pd.DataFrame:
    """
    POST one CSV batch to Census and return a DataFrame with columns:
    ['id','input_address','Match','MatchType','MatchedAddress','longitude','latitude','TigerLineId','Side']
    (some columns may be missing depending on response shape)
    """
    with open(batch_csv_path, "rb") as f:
        files = {"addressFile": (batch_csv_path.name, f, "text/csv")}
        r = requests.post(CENSUS_URL, data=CENSUS_PARAMS, files=files, timeout=300)
    r.raise_for_status()

    # Parse response (no header). Commonly:
    # 0:id,1:input_address,2:Match,3:MatchType,4:MatchedAddress,5:lon,6:lat,7:TLID,8:Side
    resp = pd.read_csv(StringIO(r.text), header=None)
    cols = resp.shape[1]

    rename = {0:"id", 1:"input_address", 2:"Match", 3:"MatchType", 4:"MatchedAddress"}
    if cols >= 7:
        rename[5] = "longitude"
        rename[6] = "latitude"
    if cols >= 9:
        rename[7] = "TigerLineId"
        rename[8] = "Side"

    resp = resp.rename(columns=rename)

    # Fallback if lon/lat returned as a single coord string
    if "longitude" not in resp.columns or "latitude" not in resp.columns:
        if 5 in resp.columns:
            resp = resp.rename(columns={5: "coords"})
            lon, lat = [], []
            for s in resp["coords"].astype(str).fillna(""):
                s2 = s.strip().strip("()")
                parts = [p.strip() for p in s2.split(",")]
                if len(parts) == 2:
                    try:
                        lon.append(float(parts[0])); lat.append(float(parts[1]))
                    except ValueError:
                        lon.append(None); lat.append(None)
                else:
                    lon.append(None); lat.append(None)
            resp["longitude"] = lon
            resp["latitude"]  = lat

    # Ensure all expected columns exist (even if empty) so downstream merge is stable
    for c in ["TigerLineId", "Side"]:
        if c not in resp.columns:
            resp[c] = None

    keep = ["id", "input_address", "Match", "MatchType", "MatchedAddress",
            "longitude", "latitude", "TigerLineId", "Side"]
    return resp[keep]

def _normalize_match(val: str) -> str:
    return MATCH_TO_PRECISION.get(str(val), "unknown")

def geocode_unique_parquet(parquet_path: Path) -> Path:
    """
    Geocode one unique-address parquet and write a geocoded parquet
    (same stem) to GEOCODE_DIR with full fields.
    """
    stem = parquet_path.stem
    out_path = GEOCODE_DIR / f"{stem}.parquet"

    base_df = pd.read_parquet(parquet_path)  # expects address_hash, SITE_* (+ full_address, count)
    req_df  = _build_request_table(base_df)

    results = []
    with tempfile.TemporaryDirectory() as tmpd:
        tmpd = Path(tmpd)
        total = len(req_df)
        if total == 0:
            # Nothing to geocode
            out = base_df.copy()
            out["match_type"] = "No_Match"
            out["MatchType"]  = None
            out["output_address"] = None
            out["longitude"] = None
            out["latitude"] = None
            out["tigerline_id"] = None
            out["tiger_side"] = None
            out["input_address"] = None
            out["batch_file"] = None
            out["SITE_LONG"] = None
            out["SITE_LAT"] = None
            out["SITE_LATLONG_PRECISION"] = "no_match"
            out["SITE_GEOCODE_DATE"] = date.today().isoformat()
            out.to_parquet(out_path, index=False)
            print(f"Wrote (empty): {out_path} rows: 0")
            return out_path

        # Split sequentially into 10k chunks (simple & reliable)
        chunks = [req_df.iloc[i:i+BATCH_SIZE].copy() for i in range(0, total, BATCH_SIZE)]

        for b, batch in enumerate(tqdm(chunks, desc=f"Submitting {stem}", ncols=100), start=1):
            csv_path = tmpd / f"batch_{b}.csv"
            _save_batch_csv(batch, csv_path)
            try:
                resp_df = _post_batch_file(csv_path)
                resp_df["batch_file"] = csv_path.name
            finally:
                csv_path.unlink(missing_ok=True)
            results.append(resp_df)

    # Combine responses
    resp_all = pd.concat(results, ignore_index=True) if results else pd.DataFrame(
        columns=["id","input_address","Match","MatchType","MatchedAddress",
                 "longitude","latitude","TigerLineId","Side","batch_file"]
    )

    # Merge back on id == address_hash
    merged = base_df.merge(resp_all.rename(columns={"id": "address_hash"}), on="address_hash", how="left")

    # Standardize/rename output fields
    merged["match_type"] = merged["Match"].fillna("No_Match")
    merged["output_address"] = merged["MatchedAddress"]
    merged["tigerline_id"] = merged["TigerLineId"]
    merged["tiger_side"] = merged["Side"]

    # Convenience fields for downstream
    merged["SITE_LONG"]  = merged["longitude"]
    merged["SITE_LAT"]   = merged["latitude"]
    merged["SITE_LATLONG_PRECISION"] = merged["match_type"].map(_normalize_match)
    merged["SITE_GEOCODE_DATE"] = date.today().isoformat()

    
    # Keep any remaining columns at the end
   
    merged.to_parquet(out_path, index=False)
    print(f"Wrote: {out_path}  rows: {len(merged)}")
    return out_path


# %%



if __name__ == "__main__":
    if AUTO_DISCOVER:
        files = sorted(UNIQUE_DIR.glob("*.parquet"))
        if not files:
            raise SystemExit(f"No parquet files found in {UNIQUE_DIR}")
        for p in files:
            geocode_unique_parquet(p)
    else:
        p = UNIQUE_DIR / f"{STEM}.parquet"
        if not p.exists():
            raise SystemExit(f"Input parquet not found: {p}")
        geocode_unique_parquet(p)



























# %%
 # Read geocoded addresses and print a sample

import pandas as pd

df = pd.read_parquet("/home/yasmeen/Geocoder/geocoded_addresses/reveal-gc-2023-7.parquet")
print(df.head(30))
print(df.columns.tolist())
print("Raw row count:", len(raw_df))
# %%

# %%
#Read raw permit file and print a sample

import pandas as pd
from pathlib import Path

# Your raw file
raw_file = Path("/home/yasmeen/Geocoder/permit_data/reveal-gc-2023-7.csv")

raw_df = pd.read_csv(raw_file, encoding="iso-8859-1", low_memory=False)
print("Raw row count:", len(raw_df))

# %%
#Read raw unique addresses file and print a sample
import pandas as pd
from pathlib import Path

raw_file = Path("/home/yasmeen/Geocoder/unique_addresses/reveal-gc-2023-7.parquet")

raw_df = pd.read_parquet(raw_file)
print("Raw row count:", len(raw_df))
print(df.columns.tolist())

# %%
#Convert parquet to csv

import pandas as pd

# Input parquet file
parquet_file = "/home/yasmeen/Geocoder/geocoded_addresses/reveal-gc-2023-7.parquet"

# Output CSV file
csv_file = "/home/yasmeen/Geocoder/geocoded_addresses/reveal-gc-2023-7.csv"

# Read parquet
df = pd.read_parquet(parquet_file)

# Save as CSV
df.to_csv(csv_file, index=False)

# %%
