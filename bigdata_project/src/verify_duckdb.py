"""
Vérification indépendante du résultat gold : on recalcule les médianes avec DuckDB, en SQL,
directement depuis le CSV bronze (sans Spark), puis on compare au gold produit par Spark.

Usage :
    python verify_duckdb.py --root s3://user-a-dechirot-ece/bigdata_project
"""
import argparse
import os

import duckdb

p = argparse.ArgumentParser()
p.add_argument("--root", required=True, help="s3://<bucket>/<prefix> ou dossier local")
root = p.parse_args().root

con = duckdb.connect()
if root.startswith("s3://"):
    con.sql("INSTALL httpfs; LOAD httpfs;")
    con.sql(f"""CREATE SECRET s3_onyxia (TYPE s3, PROVIDER credential_chain,
                ENDPOINT '{os.environ["AWS_S3_ENDPOINT"]}', REGION 'us-east-1', URL_STYLE 'path')""")

con.sql(f"""
CREATE TABLE attendu AS
WITH brut AS (
    SELECT DISTINCT * FROM read_csv('{root}/bronze/dvf/2024/dvf_2024_23.csv', header=true, all_varchar=true)
), logements AS (
    SELECT DISTINCT id_mutation, code_commune, type_local,
           TRY_CAST(valeur_fonciere AS DOUBLE)            AS valeur_fonciere,
           TRY_CAST(surface_reelle_bati AS DOUBLE)        AS surface,
           TRY_CAST(nombre_pieces_principales AS INTEGER) AS nombre_pieces
    FROM brut
    WHERE nature_mutation = 'Vente'
      AND TRY_CAST(valeur_fonciere AS DOUBLE) > 0
      AND type_local IN ('Maison', 'Appartement')
), uniques AS (
    SELECT * FROM logements
    QUALIFY count(*) OVER (PARTITION BY id_mutation) = 1
), ventes AS (
    SELECT code_commune, type_local, round(valeur_fonciere / surface, 2) AS prix_m2
    FROM uniques
    WHERE surface >= 9
      AND round(valeur_fonciere / surface, 2) BETWEEN 100 AND 10000
)
SELECT code_commune, type_local, count(*) AS nb_ventes, round(median(prix_m2), 2) AS prix_m2_median
FROM ventes GROUP BY ALL HAVING count(*) >= 5
""")

con.sql(f"""CREATE TABLE spark AS
            SELECT code_commune, type_local, nb_ventes, prix_m2_median
            FROM read_parquet('{root}/gold/prix_m2_commune/*.parquet')""")

con.sql("""CREATE TABLE ecarts AS
SELECT coalesce(a.code_commune, s.code_commune) AS code_commune,
       coalesce(a.type_local, s.type_local)     AS type_local,
       a.nb_ventes AS nb_duckdb, s.nb_ventes AS nb_spark,
       a.prix_m2_median AS median_duckdb, s.prix_m2_median AS median_spark
FROM attendu a FULL OUTER JOIN spark s USING (code_commune, type_local)
WHERE a.nb_ventes IS DISTINCT FROM s.nb_ventes
   OR abs(a.prix_m2_median - s.prix_m2_median) > 0.01 + 1e-9  -- tolerance d un centime (arrondi entre moteurs)
   OR a.prix_m2_median IS NULL OR s.prix_m2_median IS NULL
""")

n_attendu = con.sql("SELECT count(*) FROM attendu").fetchall()[0][0]
n_spark = con.sql("SELECT count(*) FROM spark").fetchall()[0][0]
n_ecarts = con.sql("SELECT count(*) FROM ecarts").fetchall()[0][0]
print(f"lignes gold DuckDB : {n_attendu} | lignes gold Spark : {n_spark} | écarts : {n_ecarts}")
if n_ecarts:
    con.sql("SELECT * FROM ecarts").show()
    raise SystemExit("VERIFICATION KO")
con.sql("SELECT * FROM attendu ORDER BY prix_m2_median DESC LIMIT 5").show()
print("VERIFICATION OK : DuckDB et Spark donnent les mêmes résultats")
