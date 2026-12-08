"""
Exemples réels des problèmes de qualité du CSV bronze DVF (pour le rapport).
Usage : uv run --with duckdb python src/quality_examples.py data/dvf_2024_23.csv
"""
import sys

import duckdb

csv = sys.argv[1]
con = duckdb.connect()
con.sql(f"CREATE VIEW brut AS SELECT * FROM read_csv('{csv}', header=true, all_varchar=true)")

QUERIES = {
    "1. Repartition des natures de mutation": """
        SELECT nature_mutation, count(*) AS lignes FROM brut GROUP BY 1 ORDER BY 2 DESC""",
    "2. Repartition des types de local (vide = terrain nu)": """
        SELECT coalesce(type_local, '(vide)') AS type_local, count(*) AS lignes
        FROM brut GROUP BY 1 ORDER BY 2 DESC""",
    "3. Doublons exacts": """
        SELECT count(*) - (SELECT count(*) FROM (SELECT DISTINCT * FROM brut)) AS doublons_exacts FROM brut""",
    "4. Mutations sur plusieurs lignes (prix total repete)": """
        SELECT count(*) AS mutations, sum(CASE WHEN n > 1 THEN 1 ELSE 0 END) AS mutations_multi_lignes,
               max(n) AS max_lignes_par_mutation
        FROM (SELECT id_mutation, count(*) AS n FROM brut GROUP BY 1)""",
    "5. Exemple : la mutation avec le plus de lignes": """
        SELECT id_mutation, type_local, valeur_fonciere, surface_reelle_bati, id_parcelle
        FROM brut WHERE id_mutation = (
            SELECT id_mutation FROM brut GROUP BY 1 ORDER BY count(*) DESC LIMIT 1)
        LIMIT 10""",
    "6. Logements sans prix ou sans surface": """
        SELECT type_local,
               count(*) FILTER (WHERE valeur_fonciere IS NULL) AS sans_prix,
               count(*) FILTER (WHERE surface_reelle_bati IS NULL OR TRY_CAST(surface_reelle_bati AS DOUBLE) < 9)
                   AS surface_absente_ou_lt_9m2
        FROM brut WHERE type_local IN ('Maison', 'Appartement') GROUP BY 1""",
    "7. Exemples de prix au m2 aberrants (< 100 ou > 10 000 EUR/m2)": """
        SELECT id_mutation, nom_commune, type_local, valeur_fonciere, surface_reelle_bati,
               round(TRY_CAST(valeur_fonciere AS DOUBLE) / TRY_CAST(surface_reelle_bati AS DOUBLE)) AS prix_m2
        FROM brut
        WHERE type_local IN ('Maison', 'Appartement') AND TRY_CAST(surface_reelle_bati AS DOUBLE) >= 9
          AND TRY_CAST(valeur_fonciere AS DOUBLE) / TRY_CAST(surface_reelle_bati AS DOUBLE) NOT BETWEEN 100 AND 10000
        ORDER BY prix_m2 LIMIT 10""",
}

for title, q in QUERIES.items():
    print(f"\n### {title}")
    con.sql(q).show(max_width=200)
