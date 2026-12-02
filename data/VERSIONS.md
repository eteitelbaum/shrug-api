# SHRUG versions in this folder

SHRUG advises against mixing releases. Until every module is updated, check this table before joining modules.

| Module | Folder | Version | Downloaded |
|---|---|---|---|
| Core keys (pc keys) | `shrug-pc-keys-csv` | 2.2 | 2026-12-02 |
| Population Census Abstract 2011 | `shrug-pca11-csv` | 2.2 | 2026-12-02 |
| Population Census Abstract 2001 | `shrug-pca01-csv` | 2.0 | 2024-08 |
| Population Census Abstract 1991 | `shrug-pca91-csv` | 2.0 | 2024-08 |
| SHRID keys (incl. `shrid_loc_names.csv`) | `shrug-shrid-keys-csv` | 2.0 | 2024-08 |
| Town Directory 1991, 2001, 2011 | `shrug-td91-csv`, `shrug-td01-csv`, `shrug-td11-csv` | 2.0 | 2024-08 |
| Village Directory 1991, 2001, 2011 | `shrug-vd91-csv`, `shrug-vd01-csv`, `shrug-vd11-csv` | 2.0 | 2024-08 |
| Open polygons: 2011 states, districts, subdistricts, villages | `shrug-pc11state-poly-gpkg`, `shrug-pc11dist-poly-gpkg`, `shrug-pc11subdist-poly-gpkg`, `shrug-pc11-village-poly-gpkg` | 2.2 | 2026-12-02 |
| Open polygons: SHRIDs | `shrug-shrid-poly-gpkg` | 2.2 | 2026-12-02 |

Polygons are stored as GeoPackage in `raw/` and GeoParquet in `processed/` (written by `convert-polygons.py`). The 2.2 subdistrict polygons are identical to 2.0 (all 5,969 geometries; 3 subdistrict names differ).

The 2.0 copies of the updated modules are in `archive/v2.0/` (raw CSV and Parquet).

This folder lived in Dropbox (`projects/shrug`) until 2026-12-02. It is now in `~/Documents/shrug-api`, backed up by Time Machine; the code is on GitHub (`eteitelbaum/shrug-api`), and the data can be downloaded again from SHRUG.

Changes since 2.0 (release notes: https://github.com/devdatalab/shrug-public/releases):

- 2.1: SHRID corrections (urban outgrowths double-counted; 525 changed and about 19,900 new 2011 SHRIDs); constituency keys with names.
- 2.2: SHRID-to-assembly-constituency mapping fixed; constituency-level aggregates changed. 2.2's PCA 2011 adds `pc11_pca_clean_ua.csv` (urban agglomerations).

Citations: `CITATIONS.bib` has both entries. Every module, polygons and keys included, cites the SHRUG paper (`almn2021`); Census tables also cite `pcindia`. Each module folder keeps its own `.bib` as downloaded.
