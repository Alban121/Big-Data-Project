"""Check of the dwelling deduplication in dvf_pipeline.py: sales where the pipeline sees 1 dwelling
but parcel/lot numbers show several (two identical dwellings sold together would be merged).
Usage: uv run --with duckdb python src/check_identical_dwellings.py data/dvf_2024_23.csv"""
import sys
import duckdb

print(duckdb.sql(f"""
WITH l AS (SELECT DISTINCT id_mutation, id_parcelle, lot1_numero, type_local, surface_reelle_bati, nombre_pieces_principales
  FROM read_csv('{sys.argv[1]}', all_varchar=true)
  WHERE nature_mutation='Vente' AND type_local IN ('Maison','Appartement') AND TRY_CAST(valeur_fonciere AS DOUBLE)>0)
SELECT type_local, count(*) AS affected_sales FROM (
  SELECT id_mutation, any_value(type_local) AS type_local,
    count(DISTINCT concat_ws('|', type_local, surface_reelle_bati, nombre_pieces_principales)) AS n_pipeline,
    count(DISTINCT concat_ws('|', id_parcelle, coalesce(lot1_numero,''), type_local, surface_reelle_bati, nombre_pieces_principales)) AS n_lots
  FROM l GROUP BY id_mutation) WHERE n_pipeline=1 AND n_lots>1 GROUP BY ALL"""))
