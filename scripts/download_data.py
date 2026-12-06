"""Download the MetroPT-3 dataset from UCI and save it as data/metropt3.csv (not committed to git)."""

import io
import os
import urllib.request
import zipfile

URL = "https://archive.ics.uci.edu/static/public/791/metropt+3+dataset.zip"
OUT = os.path.join("data", "metropt3.csv")


def main():
    os.makedirs("data", exist_ok=True)
    if os.path.exists(OUT):
        print(f"{OUT} already exists, skipping download.")
        return
    print(f"Downloading {URL} (about 30–200 MB, may take a minute) ...")
    with urllib.request.urlopen(URL) as resp:
        blob = resp.read()
    with zipfile.ZipFile(io.BytesIO(blob)) as zf:
        csvs = [n for n in zf.namelist() if n.lower().endswith(".csv")]
        if not csvs:
            raise SystemExit(f"No CSV inside the zip. Contents: {zf.namelist()}")
        print(f"Extracting {csvs[0]} -> {OUT}")
        with zf.open(csvs[0]) as src, open(OUT, "wb") as dst:
            dst.write(src.read())
    print("Done.")


if __name__ == "__main__":
    main()
