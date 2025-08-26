# %%
from pathlib import Path
import hashlib
import pandas as pd

def read_csv_strict(path, encoding="iso-8859-1"):
    import csv

    rows = []
    with open(path, "r", encoding=encoding, errors="replace", newline="") as f:
        reader = csv.reader(f, delimiter=",", quotechar='"', skipinitialspace=True)
        for row in reader:
            rows.append(row)

    if not rows:
        return pd.DataFrame()

    # Clean BOM if present
    header = rows[0]
    if header:
        header[0] = header[0].lstrip("\ufeff")

    num_cols = len(header)

    fixed_rows = []
    for r in rows[1:]:
        if len(r) < num_cols:
            r = r + [""] * (num_cols - len(r))      # pad short rows
        elif len(r) > num_cols:
            r = r[:num_cols]                        # truncate extras
        fixed_rows.append(r)

    return pd.DataFrame(fixed_rows, columns=header)




# %%


def hash_address(row):
    """Generate a hash for a given address"""
    full_address = (
        f"{row['SITE_ADDRS']}|{row['SITE_CITY']}|{row['SITE_STATE']}|{row['SITE_ZIP']}"
    )
    return hashlib.sha256(full_address.encode()).hexdigest()


def unique_full_addresses(df: pd.DataFrame) -> pd.DataFrame:
    # load csvs
    cols_to_keep = ["PERMITID","SITE_ADDRS", "SITE_CITY", "SITE_STATE", "SITE_ZIP"]
    df = df[cols_to_keep]

    df["full_address"] = (
        df["SITE_ADDRS"].astype(str).str.strip() + ", " +
        df["SITE_CITY"].astype(str).str.strip() + ", " +
        df["SITE_STATE"].astype(str).str.strip() + " " +
        df["SITE_ZIP"].astype(str).str.strip()
    ).str.replace(r"\s+", " ", regex=True).str.strip(", ")

    # create address hash col
    #df["address_hash"] = df.apply(hash_address, axis=1)
    #group_cols = ["SITE_ADDRS", "SITE_CITY", "SITE_STATE", "SITE_ZIP", "full_address", "address_hash"]
    df["address_hash"]= df["full_address"].apply(lambda x: hashlib.sha256(x.encode()).hexdigest())
    
    unique_addresses = df.drop_duplicates(subset=["full_address", "address_hash"]).reset_index(drop=True)
    
    return unique_addresses
    
    #cols_to_keep.append("address_hash")
    # extract unique addresses
    # unique_addresses = df.drop_duplicates(subset=["full_address"]).reset_index(
    #     drop=True
    # )
   



def write_unique_addresses(df: pd.DataFrame, path: Path) -> str:
    out_dir = Path("/home/yasmeen/Geocoder/unique_addresses")
    out_dir.mkdir(parents=True, exist_ok=True)

    output_name = str(out_dir / f"{path.stem}.parquet")
    df.to_parquet(output_name, index=False)
    return output_name



def main(df: pd.DataFrame, path: Path) -> str:
    """
    Generate unique addresses and write them to parquet.
    Returns the path to the written file.
    """
    unique_df = unique_full_addresses(df)
    outname = write_unique_addresses(unique_df, path)
    return outname


def _read_input(path: Path, encoding="iso-8859-1") -> pd.DataFrame:
    """Read a single CSV or all CSVs in a directory using the robust reader."""
    if path.is_dir():
        csvs = sorted(path.glob("*.csv"))
        if not csvs:
            raise FileNotFoundError(f"No CSV files found in directory: {path}")
        frames = [read_csv_strict(p, encoding=encoding) for p in csvs]
        return pd.concat(frames, ignore_index=True)
    else:
        return read_csv_strict(path, encoding=encoding)


# %% verify that file can be read

if __name__ == "__main__":
    import duckdb

    # handle paths
    sample_rel_path = "/home/yasmeen/Geocoder/permit_data/permit_data_2023/reveal-gc-2023-3.csv"
    filepath = Path(sample_rel_path).resolve()
    # data IO
    file_to_df = _read_input(filepath)

    new_filename = main(file_to_df, filepath)
    print(duckdb.sql(f"SELECT * FROM read_parquet('{new_filename}')").to_df().head())













# %%
import pandas as pd

path = "/home/yasmeen/Geocoder/unique_addresses/reveal-gc-2023-1.parquet"

# Read the parquet
df = pd.read_parquet(path)

# Print column names and count
cols = df.columns.tolist()
print("Total columns:", len(cols))
print("Column names:", cols)




# %%
# Show a sample of the data
print("\nSample rows:")
print(df.head())


print("Unique check:", len(df) == df["full_address"].nunique())
# %%
print("All rows unique:", not df.duplicated().any())

# %%
