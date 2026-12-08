"""
Pipeline DVF Creuse 2024 : bronze (CSV brut) -> silver (ventes nettoyées) -> gold (prix médian au m²).

Usage (voir run_pipeline.sh) :
    spark-submit dvf_pipeline.py --bucket user-a-dechirot-ece [--prefix bigdata_project]

Question : quel est le prix médian au m² des maisons et des appartements
par commune de la Creuse en 2024 ?
"""
import argparse

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

# Bornes de prix au m² jugées plausibles (Creuse 2024). Hors bornes = valeur aberrante.
PRIX_M2_MIN = 100
PRIX_M2_MAX = 10_000
SURFACE_MIN = 9          # m², surface habitable minimale légale
MIN_VENTES_COMMUNE = 5   # en dessous, la médiane n'est pas significative


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--bucket", required=True)
    p.add_argument("--prefix", default="bigdata_project")
    p.add_argument("--input", default=None, help="chemin explicite du CSV bronze (tests locaux)")
    p.add_argument("--output", default=None, help="racine de sortie explicite (tests locaux)")
    return p.parse_args()


def main():
    args = parse_args()
    root = args.output or f"s3a://{args.bucket}/{args.prefix}"
    bronze = args.input or f"{root}/bronze/dvf/2024/dvf_2024_23.csv"

    spark = SparkSession.builder.appName("dvf-creuse-2024").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    # ---------- BRONZE : lecture brute, tout en string (codes INSEE à garder tels quels) ----------
    raw = spark.read.csv(bronze, header=True, inferSchema=False)
    quality = {"01_lignes_brutes": raw.count()}

    # ---------- SILVER ----------
    df = raw.select(
        "id_mutation",
        F.to_date("date_mutation").alias("date_mutation"),
        "nature_mutation",
        F.col("valeur_fonciere").cast("double").alias("valeur_fonciere"),
        "code_commune",
        "nom_commune",
        "type_local",
        F.col("surface_reelle_bati").cast("double").alias("surface_reelle_bati"),
        F.col("nombre_pieces_principales").cast("int").alias("nombre_pieces"),
    )

    # 1. Lignes strictement identiques
    n = df.count()
    df = df.dropDuplicates()
    quality["02_doublons_exacts_supprimes"] = n - df.count()

    # 2. Ne garder que les ventes (pas d'échange, adjudication, VEFA...)
    n = df.count()
    df = df.filter(F.col("nature_mutation") == "Vente")
    quality["03_lignes_hors_vente"] = n - df.count()

    # 3. Prix manquant
    n = df.count()
    df = df.filter(F.col("valeur_fonciere").isNotNull() & (F.col("valeur_fonciere") > 0))
    quality["04_lignes_sans_prix"] = n - df.count()

    # 4. Une mutation = plusieurs lignes (parcelles, dépendances, plusieurs logements),
    #    et valeur_fonciere est le prix TOTAL répété sur chaque ligne.
    #    On ne garde que les mutations contenant exactement 1 logement (Maison ou Appartement),
    #    sinon le prix ne peut pas être attribué à un seul bien.
    logements = df.filter(F.col("type_local").isin("Maison", "Appartement"))
    quality["05_lignes_dependance_terrain_local_pro"] = df.count() - logements.count()
    # même logement répété sur plusieurs parcelles -> une seule ligne
    logements = logements.dropDuplicates(
        ["id_mutation", "type_local", "surface_reelle_bati", "nombre_pieces"])
    w = Window.partitionBy("id_mutation")
    logements = logements.withColumn("nb_logements", F.count("*").over(w))
    multi = logements.filter(F.col("nb_logements") > 1)
    quality["06_mutations_multi_logements_exclues"] = multi.select("id_mutation").distinct().count()
    ventes = logements.filter(F.col("nb_logements") == 1).drop("nb_logements")

    # 5. Surface manquante ou trop petite
    n = ventes.count()
    ventes = ventes.filter(F.col("surface_reelle_bati") >= SURFACE_MIN)
    quality["07_ventes_surface_absente_ou_lt_9m2"] = n - ventes.count()

    # 6. Prix au m² aberrant
    ventes = ventes.withColumn("prix_m2", F.round(F.col("valeur_fonciere") / F.col("surface_reelle_bati"), 2))
    n = ventes.count()
    aberrants = ventes.filter((F.col("prix_m2") < PRIX_M2_MIN) | (F.col("prix_m2") > PRIX_M2_MAX))
    quality["08_ventes_prix_m2_aberrant"] = aberrants.count()
    ventes = ventes.filter(F.col("prix_m2").between(PRIX_M2_MIN, PRIX_M2_MAX))

    silver = ventes.select("id_mutation", "date_mutation", "code_commune", "nom_commune",
                           "type_local", "surface_reelle_bati", "nombre_pieces",
                           "valeur_fonciere", "prix_m2")
    quality["09_ventes_silver"] = silver.count()
    silver.write.mode("overwrite").parquet(f"{root}/silver/dvf_ventes_2024")

    # ---------- GOLD ----------
    agg = [
        F.count("*").alias("nb_ventes"),
        F.round(F.median("prix_m2"), 2).alias("prix_m2_median"),
        F.round(F.avg("prix_m2"), 2).alias("prix_m2_moyen"),
        F.round(F.median("surface_reelle_bati"), 1).alias("surface_mediane"),
    ]
    gold_commune = (silver.groupBy("code_commune", "nom_commune", "type_local").agg(*agg)
                    .filter(F.col("nb_ventes") >= MIN_VENTES_COMMUNE)
                    .orderBy(F.desc("prix_m2_median")))
    gold_dept = silver.groupBy("type_local").agg(*agg).orderBy("type_local")

    gold_commune.write.mode("overwrite").parquet(f"{root}/gold/prix_m2_commune")
    gold_dept.write.mode("overwrite").parquet(f"{root}/gold/prix_m2_departement")
    # copie CSV lisible pour la vérification indépendante
    gold_commune.coalesce(1).write.mode("overwrite").option("header", True) \
        .csv(f"{root}/gold/prix_m2_commune_csv")

    # ---------- Trace d'exécution (à capturer pour evidence/) ----------
    print("\n===== QUALITE DES DONNEES =====")
    for k, v in quality.items():
        print(f"{k:45s} {v:>8}")
    print("\n===== GOLD : département 23 =====")
    gold_dept.show(truncate=False)
    print("===== GOLD : top 10 communes (prix médian au m²) =====")
    gold_commune.show(10, truncate=False)
    print(f"communes x type retenues (>= {MIN_VENTES_COMMUNE} ventes) : {gold_commune.count()}")

    spark.stop()


if __name__ == "__main__":
    main()
