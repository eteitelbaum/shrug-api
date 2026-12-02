# SHRUG Data Notes

What we learned about SHRUG while building 2011 district maps for SATP incidents (December 2026). Versions and download dates are in `data/VERSIONS.md`; citations in `data/CITATIONS.bib`.

## Versions

- SHRUG 2.2 (August 2026) is current. Release notes: https://github.com/devdatalab/shrug-public/releases
- 2.1 corrected SHRIDs (urban outgrowths were double-counted; 525 changed and about 19,900 new 2011 SHRIDs). 2.2 fixed the SHRID-to-assembly-constituency mapping.
- Neither release changed the 2011 administrative units. The 2.2 subdistrict polygons are identical to 2.0 (all 5,969 geometries; 3 subdistrict names differ).
- SHRUG advises against mixing releases. This folder currently mixes 2.0 and 2.2 modules; see `data/VERSIONS.md`.

## What the modules are

- **Core keys** (`shrug-pc-keys-csv`) are crosswalks: each SHRID (SHRUG's village and town unit, matched across census years) to its 1991, 2001, and 2011 Census village or town, and to its district and subdistrict.
- `pc11r_shrid_key.csv` (villages) and `pc11u_shrid_key.csv` (towns) also carry each unit's area and total population (`pc11_pca_tot_p`). Summed by district they match the official 2011 totals: urban India exactly, Chhattisgarh exactly (25,545,198), all India 1,210,741,676 vs. 1,210,854,977 official (0.01% short, all rural).
- **Population Census Abstract 2011** (`shrug-pca11-csv`) comes at several levels: SHRID, district (`pc11dist`, 640 rows), subdistrict (`pc11subdist`, 5,989 rows), assembly constituency, and (new in 2.2) urban agglomeration. Useful columns: `pc11_pca_tot_p` (total), `pc11_pca_p_st` (scheduled tribes), `pc11_pca_p_sc` (scheduled castes), `pc11_pca_p_lit` (literate).

## IDs

- 2011 IDs are text with leading zeros: `pc11_state_id` "01", `pc11_district_id` "001", `pc11_subdistrict_id` "00001". Read them as strings; as numbers they match nothing.
- `shrid2` is version-state-district-subdistrict-village, e.g. `11-01-001-00001-000002`, so state and district codes can be parsed from it.
- DuckDB's `read_csv_auto` keeps the leading zeros (it detects these columns as VARCHAR); `convert-to-parquet.py` is safe.
- District `01-000` is the part of Jammu and Kashmir the 2011 Census did not cover: it has a polygon but no name or population.

## Open polygons

Source: https://docs.devdatalab.org/SHRUG-Construction-Details/shrug-open-source-polygons/

- **Where they come from:** stitched together from open sources that were each incomplete: SEDAC (Columbia; 1991 and 2001 maps), Bharatmaps, Datameet, and the Administrative Atlas of India. Linked by Census location codes, georeferenced where needed, checked against satellite imagery and OpenStreetMap.
- **Estimated village boundaries:** where a source had only a village's location, boundaries were generated as Thiessen polygons, sized by the village directory area.
- **Accuracy:** village and town boundaries have "0–2 km of measurement error." Against SHRUG's proprietary maps, a third of village centroids are within 500 m and two-thirds within 1 km. SHRUG calls the proprietary boundaries "slightly more accurate."
- **Constituency maps** are proprietary; SHRUG points to Datameet's open assembly constituency files instead.
- **Files:** state (35), district (641, with `district_name`), subdistrict (5,969, with `subdistrict_name`), village (648,878), SHRID (595,438). All EPSG:4326. GeoPackage in `data/raw/`, GeoParquet in `data/processed/` (`data/convert-polygons.py`).

## File formats and simplification

- For the same shapes, GeoJSON is much larger than GeoPackage: full-detail 2011 districts are 31.6 MB as GeoPackage, 83.4 MB as GeoJSON. GeoParquet is smaller still and can be queried with DuckDB.
- A light web map comes from simplification, not from the format. A vertex is one corner point of a polygon outline; file size follows the vertex count.
- Districts: 1.9 million vertices at full detail; 88,000 after simplifying (1.9 MB GeoJSON).
- Recipe (in the DATS 6401 repo, `midterm/prep_boundaries.py`):
  1. Snap to a 0.0005-degree grid (about 50 m) so neighbors share borders exactly.
  2. Simplify with geopandas `simplify_coverage(0.02)` (about 2 km), which simplifies shared borders together, so there are no gaps or overlaps.
  3. Round coordinates to 3 decimals.
- Dissolving SHRUG subdistricts into districts gives nearly the same shapes as SHRUG's district file (median overlap 99.96% after simplification), but SHRUG's subdistricts are not a clean coverage, so snap before dissolving.

## Spatial joins

- **Join on full-detail polygons; draw with simplified ones.** Simplification moves borders by up to about 2 km. With the simplified districts, 57 of 7,275 geocoded SATP incidents (0.8%) land in a different district than with the full-detail polygons. Subdistricts have more borders, so more points flip there.
- With 0–2 km boundary error, points near a border can land on the wrong side even at full detail.

## Blocks vs. subdistricts

- **Subdistrict** (tehsil, taluka, mandal): revenue administration (land records, magistracy). The Census unit below the district, and SHRUG's subdistrict polygons.
- **Block** (community development block): development administration (rural schemes, the middle tier of panchayats).
- They coincide in some states (Andhra Pradesh mandals do both jobs; Maharashtra talukas mostly match blocks) and are separate units elsewhere (e.g., Chhattisgarh, Odisha). Possibly the 2011 Census used blocks as subdistricts in Jharkhand, Bihar, and West Bengal; not verified.
- SATP coded blocks against SHRUG subdistrict names (exact match after removing case and punctuation): Maharashtra 88%, Bihar 82%, Jharkhand 72%, Odisha 65%, Andhra Pradesh 63%, West Bengal 52%, Chhattisgarh 52%.

## License

- SHRUG is CC BY-NC-SA 4.0. Attribution (cite Asher, Lunt, Matsuura and Novosad 2021; Census tables also cite the Census of India), non-commercial, share-alike.
- Share-alike applies to data derived from SHRUG (e.g., simplified boundaries, joined population), not to code that uses it.
- SHRUG's README asks that data linked to SHRUG be published with SHRUG identifiers.
- Commercial use needs separate terms from Development Data Lab.
- Indian government data on data.gov.in is under the Government Open Data License – India (attribution; commercial use allowed). SHRUG's NC terms cover SHRUG's own work (SHRIDs, polygons, keys, cleaning), not the underlying public Census tables.

## Hosting a mirror without a server

- Parquet files on Hugging Face Datasets, read with DuckDB or polars over `hf://` paths, fetch only the columns and row groups a query needs. Thin R and Python packages can wrap the paths (like `vdemdata`).
- A server (this repo's FastAPI code) is needed only for metered or paid access, usage tracking, or server-side lookups (e.g., which village contains a coordinate).
- GitHub suits code and small tables, not the multi-GB polygon and village files.
- A public mirror carries SHRUG's license; do it with Development Data Lab rather than around them.
