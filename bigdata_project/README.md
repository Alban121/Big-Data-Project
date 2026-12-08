# Real estate prices in Creuse (DVF 2024): S3 → Spark → DuckDB pipeline

## Authors

Group 06 (Gr06)

- DECHIROT Alban
- FIEVET Paul

## Prerequisites

- ECE Onyxia account with a **vscode-pyspark** service (image `inseefrlab/onyxia-vscode-pyspark:py3.13.15-spark4.1.1`, Spark 4.1.1).
- Access to Onyxia's S3 storage (credentials injected in the service: `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`, `AWS_S3_ENDPOINT`).
- Tools shipped with the image: `aws` CLI, `spark-submit`, `uv` (DuckDB is installed on the fly by `uv run --with duckdb`).

## Dataset

| | |
|---|---|
| Name | Demandes de valeurs foncières géolocalisées (DVF, French property transactions), year 2024, département 23 (Creuse) |
| URL | https://files.data.gouv.fr/geo-dvf/latest/csv/2024/departements/23.csv.gz ([data.gouv.fr page](https://www.data.gouv.fr/datasets/5cc1b94a634f4165e96436c1)) |
| License | Licence Ouverte / Open Licence 2.0 (Etalab) |
| Download date | 2026-12-07 |
| Size | 3.5 MB (uncompressed CSV), 21,637 rows + header, 40 columns |

## Problem statement

What is the median price per m² of houses and apartments in each municipality of Creuse in 2024?
Raw DVF data cannot be used directly (one sale spans several rows with the total price repeated, outbuildings, missing surfaces, outliers).
The pipeline cleans these sales and produces a ranking of municipalities by median price per m², verified independently.

## S3 paths

Bucket: `user-a-dechirot-ece`

| Layer | Prefix | Format |
|---|---|---|
| Bronze (raw) | `s3://user-a-dechirot-ece/bigdata_project/bronze/dvf/2024/dvf_2024_23.csv` | CSV |
| Silver (clean sales) | `s3://user-a-dechirot-ece/bigdata_project/silver/dvf_ventes_2024/` | Parquet |
| Gold (price per municipality) | `s3://user-a-dechirot-ece/bigdata_project/gold/prix_m2_commune/` (+ `_csv/`) | Parquet / CSV |
| Gold (département-level price) | `s3://user-a-dechirot-ece/bigdata_project/gold/prix_m2_departement/` | Parquet |

## Reproduction

From a terminal of the vscode-pyspark service, at the root of the cloned repository:

```bash
# 0. Variables (set the bucket to your own namespace)
export LAB_BUCKET_NAME=user-a-dechirot-ece
cd bigdata_project

# 1. Ingestion: download the raw data and store it in bronze on S3
mkdir -p data && cd data
curl -sSfL -o dvf_2024_23.csv.gz https://files.data.gouv.fr/geo-dvf/latest/csv/2024/departements/23.csv.gz
gunzip -kf dvf_2024_23.csv.gz
aws s3 --profile default cp dvf_2024_23.csv "s3://$LAB_BUCKET_NAME/bigdata_project/bronze/dvf/2024/dvf_2024_23.csv"
cd ..

# 2. Spark processing (bronze -> silver -> gold), then independent DuckDB verification
chmod +x src/run_pipeline.sh
./src/run_pipeline.sh

# 3. Check the bucket content
aws s3 --profile default ls "s3://$LAB_BUCKET_NAME/bigdata_project/" --recursive --human-readable
```

**Restart**: every write uses `overwrite` mode, so the pipeline is idempotent. On failure, simply run `./src/run_pipeline.sh` again. If S3 returns `ExpiredToken` / `403`, the temporary credentials have expired: copy the new ones from Onyxia (*My account → Storage connection*) or restart the service, then rerun.

**Expected output**: the script prints the data quality report (rows dropped at each step), the gold tables, then `VERIFICATION OK`. Execution screenshots are in `evidence/`.
