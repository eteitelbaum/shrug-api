# Convert the SHRUG polygon GeoPackages in data/raw to GeoParquet in data/processed.
#
# Each data/raw/shrug-*-poly-gpkg folder becomes data/processed/shrug-*-poly-parquet,
# one .parquet per .gpkg. GeoParquet is smaller and faster to read than GeoPackage and
# can be queried with DuckDB's spatial extension. ID columns are kept as text, so
# leading zeros survive (e.g., pc11_district_id "001").
#
# Run from the repository root:
#     shrugenv/bin/python data/convert-polygons.py

from pathlib import Path

import geopandas as gpd

DATA = Path(__file__).resolve().parent
RAW, PROCESSED = DATA / "raw", DATA / "processed"


def main() -> None:
    for folder in sorted(RAW.glob("shrug-*-poly-gpkg")):
        out = PROCESSED / folder.name.replace("-gpkg", "-parquet")
        out.mkdir(parents=True, exist_ok=True)
        for gpkg in sorted(folder.glob("*.gpkg")):
            gdf = gpd.read_file(gpkg, use_arrow=True)
            target = out / f"{gpkg.stem}.parquet"
            gdf.to_parquet(target, compression="zstd")
            print(f"{folder.name}/{gpkg.name}: {len(gdf):,} rows, {gdf.crs} -> "
                  f"{target.relative_to(DATA)} ({target.stat().st_size / 1e6:.0f} MB)")


if __name__ == "__main__":
    main()
