# %%
import pandas as pd
from pathlib import Path
import geopandas as gpd

YEAR= 2023
OUT_DIR = Path("../streamlit/shapefiles")
INCLUDE_PR= False

BASE= f"https://www2.census.gov/geo/tiger/TIGER{YEAR}"
OUT_DIR.mkdir(parents=True, exist_ok=True)



# %%


STATE_FIPS = [
    "01","02","04","05","06","08","09","10","11","12","13","15","16","17","18","19",
    "20","21","22","23","24","25","26","27","28","29","30","31","32","33","34","35",
    "36","37","38","39","40","41","42","44","45","46","47","48","49","50","51","53",
    "54","55","56"
]


if INCLUDE_PR:
    STATE_FIPS += ["72"]



    print("Config OK:", YEAR, OUT_DIR.resolve(), "PR included?" , INCLUDE_PR)

# %%
# --- STATE SHAPEFILES ---
state_url = f"{BASE}/STATE/tl_{YEAR}_us_state.zip"
state_out = OUT_DIR / f"tl_{YEAR}_states.parquet"

print("Reading:", state_url)
gdf_state = gpd.read_file(state_url)
gdf_state.to_parquet(state_out)

print("Wrote:", state_out.name, "rows:", len(gdf_state))
gdf_state.head()
# %%

# --- COUNTY SHAPEFILES(national) ---
county_url = f"{BASE}/COUNTY/tl_{YEAR}_us_county.zip"
county_out = OUT_DIR / f"tl_{YEAR}_countyfiles.parquet"

print("Reading:", county_url)
gdf_county = gpd.read_file(county_url)
gdf_county.to_parquet(county_out)

print("Wrote:", county_out.name, "rows:", len(gdf_county))
gdf_county.head()


# %%

# --- Cell 4: PLACE (per-state) ---
place_parts = []
for fips in STATE_FIPS:
    url = f"{BASE}/PLACE/tl_{YEAR}_{fips}_place.zip"
    try:
        print("Reading:", url)
        place_parts.append(gpd.read_file(url))
    except Exception as e:
        # Some shards may not exist in some years; skip quietly
        print("  Skipped:", url, "->", str(e).splitlines()[-1])

if not place_parts:
    raise RuntimeError("No PLACE shards were read. Check YEAR or connectivity.")

gdf_place = gpd.GeoDataFrame(pd.concat(place_parts, ignore_index=True), crs=place_parts[0].crs)
place_out = OUT_DIR / f"tl_{YEAR}_placefiles.parquet"
gdf_place.to_parquet(place_out)

print("Wrote:", place_out.name, "rows:", len(gdf_place))
gdf_place.head()


# %%

# ---  COUSUB SHAPEFILES ---
cousub_parts = []
for fips in STATE_FIPS:
    url = f"{BASE}/COUSUB/tl_{YEAR}_{fips}_cousub.zip"
    try:
        print("Reading:", url)
        cousub_parts.append(gpd.read_file(url))
    except Exception as e:
        print("  Skipped:", url, "->", str(e).splitlines()[-1])

if not cousub_parts:
    raise RuntimeError("No COUSUB shards were read. Check YEAR or connectivity.")

gdf_cousub = gpd.GeoDataFrame(pd.concat(cousub_parts, ignore_index=True), crs=cousub_parts[0].crs)
cousub_out = OUT_DIR / f"tl_{YEAR}_cousubdiv.parquet"
gdf_cousub.to_parquet(cousub_out)

print("Wrote:", cousub_out.name, "rows:", len(gdf_cousub))
gdf_cousub.head()




# %%

# tiger_parquets_asset.py
from pathlib import Path
import pandas as pd
import geopandas as gpd
from dagster import asset, AssetExecutionContext, Definitions

@asset(
    name="tiger_parquets",
    config_schema={
        "year": int,            # e.g., 2023
        "out_dir": str,         # e.g., "../streamlit/shapefiles"
        "include_pr": bool,     # True/False
    },
    description="Download TIGER shapefiles (STATE, COUNTY, PLACE, COUSUB) for a given year and write Parquet files.",
)
def tiger_parquets(context: AssetExecutionContext) -> dict:
    
    cfg = context.op_config
    YEAR = cfg["year"]
    OUT_DIR = Path(cfg["out_dir"])
    INCLUDE_PR = cfg["include_pr"]

    BASE = f"https://www2.census.gov/geo/tiger/TIGER{YEAR}"
    OUT_DIR.mkdir(parents=True, exist_ok=True)

    STATE_FIPS = [
        "01","02","04","05","06","08","09","10","11","12","13","15","16","17","18","19",
        "20","21","22","23","24","25","26","27","28","29","30","31","32","33","34","35",
        "36","37","38","39","40","41","42","44","45","46","47","48","49","50","51","53",
        "54","55","56"
    ]
    if INCLUDE_PR:
        STATE_FIPS += ["72"]

    context.log.info(f"Config OK: year={YEAR}, out_dir={OUT_DIR.resolve()}, include_pr={INCLUDE_PR}")

    outputs = {}

    # --- STATE (national) ---
    state_url = f"{BASE}/STATE/tl_{YEAR}_us_state.zip"
    state_out = OUT_DIR / f"tl_{YEAR}_states.parquet"
    context.log.info(f"Reading: {state_url}")
    gdf_state = gpd.read_file(state_url)
    gdf_state.to_parquet(state_out)
    context.log.info(f"Wrote: {state_out.name} rows: {len(gdf_state)}")
    outputs["state"] = str(state_out)

    # --- COUNTY (national) ---
    county_url = f"{BASE}/COUNTY/tl_{YEAR}_us_county.zip"
    county_out = OUT_DIR / f"tl_{YEAR}_countyfiles.parquet"
    context.log.info(f"Reading: {county_url}")
    gdf_county = gpd.read_file(county_url)
    gdf_county.to_parquet(county_out)
    context.log.info(f"Wrote: {county_out.name} rows: {len(gdf_county)}")
    outputs["county"] = str(county_out)

    # --- PLACE (per-state) ---
    place_parts = []
    for fips in STATE_FIPS:
        url = f"{BASE}/PLACE/tl_{YEAR}_{fips}_place.zip"
        try:
            context.log.info(f"Reading: {url}")
            place_parts.append(gpd.read_file(url))
        except Exception as e:
            context.log.warning(f"Skipped: {url} -> {str(e).splitlines()[-1]}")
    if not place_parts:
        raise RuntimeError("No PLACE shards were read. Check YEAR or connectivity.")
    gdf_place = gpd.GeoDataFrame(pd.concat(place_parts, ignore_index=True), crs=place_parts[0].crs)
    place_out = OUT_DIR / f"tl_{YEAR}_placefiles.parquet"
    gdf_place.to_parquet(place_out)
    context.log.info(f"Wrote: {place_out.name} rows: {len(gdf_place)}")
    outputs["place"] = str(place_out)

    # --- COUSUB (per-state) ---
    cousub_parts = []
    for fips in STATE_FIPS:
        url = f"{BASE}/COUSUB/tl_{YEAR}_{fips}_cousub.zip"
        try:
            context.log.info(f"Reading: {url}")
            cousub_parts.append(gpd.read_file(url))
        except Exception as e:
            context.log.warning(f"Skipped: {url} -> {str(e).splitlines()[-1]}")
    if not cousub_parts:
        raise RuntimeError("No COUSUB shards were read. Check YEAR or connectivity.")
    gdf_cousub = gpd.GeoDataFrame(pd.concat(cousub_parts, ignore_index=True), crs=cousub_parts[0].crs)
    cousub_out = OUT_DIR / f"tl_{YEAR}_cousubdiv.parquet"
    gdf_cousub.to_parquet(cousub_out)
    context.log.info(f"Wrote: {cousub_out.name} rows: {len(gdf_cousub)}")
    outputs["cousub"] = str(cousub_out)

    return outputs