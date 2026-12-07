# Business failures in France and the ECB rate hikes

Big Data Frameworks final project, ECE Paris, ING4, fall 2026.

## Authors

- FIÉVET Paul
- DECHIROT Alban

## Prerequisites

- An Onyxia `vscode-pyspark` service with access to the S3 bucket of the namespace
- [uv](https://docs.astral.sh/uv/) for the Python project
- DuckDB and dbt with the `dbt-duckdb` adapter (versions: TODO)
- PySpark, only to run the alternative pipeline used for the comparison

## Dataset

| Source | Content | URL | License | Download date | Size |
|---|---|---|---|---|---|
| INSEE BDM, family "Défaillances d'entreprises" | 280 raw series: France, regions × sectors, departments | https://www.insee.fr/fr/plan-du-site/famille-bdm/102773703 | Licence Ouverte 2.0 (Etalab), "Source : Insee" | TODO | about 1.07 MB |
| INSEE BDM, family "Créations d'entreprises - Méthode 2022" | 340 raw series, all types of companies: France, regions × sectors, departments | https://www.insee.fr/fr/plan-du-site/famille-bdm/116025894 | Licence Ouverte 2.0 (Etalab), "Source : Insee" | TODO | about 1.85 MB |
| Banque de France, Webstat (MIR1) | Interest rate on new loans to non-financial corporations, monthly | TODO | TODO | TODO | a few KB |
| European Central Bank | Key ECB interest rates (deposit facility, main refinancing operations) | https://www.ecb.europa.eu/stats/policy_and_exchange_rates/key_ecb_interest_rates/html/index.en.html | TODO | TODO | a few KB |

Total raw size: about 3 MB (the project limit is 1 to 5 MB). The INSEE sizes are the sizes of the unzipped CSV files (values and metadata) of each series.

## Problem statement

The ECB raised its key interest rates from July 2022 to September 2023. Did the number of business failures in France rise after these hikes, with which delay, and in which departments first? We compare failures with company creations, the cost of bank loans and the ECB rates, quarter by quarter, from 2012.

## S3 paths

Bucket: `s3://<namespace>/` (TODO)

- Raw data (bronze layer): `bronze/insee/defaillances/`, `bronze/insee/creations/`, `bronze/bdf/`, `bronze/ecb/`
- Processed data: `silver/` (cleaned and typed series), `gold/` (department × quarter table joined with the rates)

## Reproduction

TODO: step-by-step commands (ingestion, dbt build, verification, Spark comparison), and how to restart each step.
