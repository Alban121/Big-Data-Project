"""
Benchmark Spark vs DuckDB on the same workload: bronze CSV -> clean sales -> gold medians per municipality.

Both engines apply exactly the same rules as dvf_pipeline.py (silver) and compute the same gold table.
Nothing is written: the 135 gold rows are collected, so we time reading + transformations only.

Usage (see run_benchmark.sh):
    spark-submit --master "local[*]" benchmark.py --engine spark  --input s3a://<bucket>/.../dvf_2024_23.csv
    uv run --with duckdb python benchmark.py   --engine duckdb --input s3://<bucket>/.../dvf_2024_23.csv
Options: --runs 3 (number of timed runs, we keep the best one), --output result.csv (gold rows, to compare engines)
"""
import argparse
import csv
import os
import statistics
import time

# Same thresholds as dvf_pipeline.py
PRIX_M2_MIN, PRIX_M2_MAX = 100, 10_000
SURFACE_MIN = 9
MIN_VENTES_COMMUNE = 5


# ---------------------------------------------------------------- Spark
def spark_engine():
    from pyspark.sql import SparkSession, Window
    from pyspark.sql import functions as F

    # Session start = JVM side services, executors, S3 connector. Timed apart: it is a fixed cost.
    t0 = time.perf_counter()
    spark = SparkSession.builder.appName("dvf-benchmark").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    startup = time.perf_counter() - t0
    cores = spark.sparkContext.defaultParallelism

    def gold(path):
        raw = spark.read.csv(path, header=True, inferSchema=False)
        df = (raw.select(
                "id_mutation", "nature_mutation", "code_commune", "type_local",
                F.col("valeur_fonciere").cast("double").alias("valeur_fonciere"),
                F.col("surface_reelle_bati").cast("double").alias("surface"),
                F.col("nombre_pieces_principales").cast("int").alias("nombre_pieces"),
                F.to_date("date_mutation").alias("date_mutation"), "nom_commune")
              .dropDuplicates()
              .filter((F.col("nature_mutation") == "Vente") & (F.col("valeur_fonciere") > 0))
              .filter(F.col("type_local").isin("Maison", "Appartement"))
              .dropDuplicates(["id_mutation", "type_local", "surface", "nombre_pieces"]))
        # keep the sales of exactly one dwelling (the price is the total of the sale)
        df = (df.withColumn("n", F.count("*").over(Window.partitionBy("id_mutation")))
                .filter(F.col("n") == 1)
                .filter(F.col("surface") >= SURFACE_MIN)
                .withColumn("prix_m2", F.round(F.col("valeur_fonciere") / F.col("surface"), 2))
                .filter(F.col("prix_m2").between(PRIX_M2_MIN, PRIX_M2_MAX)))
        res = (df.groupBy("code_commune", "type_local")
                 .agg(F.count("*").alias("nb_ventes"), F.round(F.median("prix_m2"), 2).alias("prix_m2_median"))
                 .filter(F.col("nb_ventes") >= MIN_VENTES_COMMUNE))
        # collect() is the action: before it, Spark has only built a plan (lazy evaluation)
        return [(r.code_commune, r.type_local, r.nb_ventes, r.prix_m2_median) for r in res.collect()]

    return gold, startup, cores, spark.stop


# ---------------------------------------------------------------- DuckDB
def duckdb_engine():
    import duckdb

    t0 = time.perf_counter()
    con = duckdb.connect()
    if os.environ.get("AWS_S3_ENDPOINT"):
        con.sql("INSTALL httpfs; LOAD httpfs;")
        con.sql(f"""CREATE SECRET s3_onyxia (TYPE s3, PROVIDER credential_chain,
                    ENDPOINT '{os.environ["AWS_S3_ENDPOINT"]}', REGION 'us-east-1', URL_STYLE 'path')""")
    startup = time.perf_counter() - t0
    cores = con.sql("SELECT current_setting('threads')").fetchall()[0][0]

    def gold(path):
        path = path.replace("s3a://", "s3://")
        return con.sql(f"""
        WITH silver1 AS (
            SELECT DISTINCT id_mutation, nature_mutation, code_commune, type_local,
                   TRY_CAST(valeur_fonciere AS DOUBLE)            AS valeur_fonciere,
                   TRY_CAST(surface_reelle_bati AS DOUBLE)        AS surface,
                   TRY_CAST(nombre_pieces_principales AS INTEGER) AS nombre_pieces,
                   TRY_CAST(date_mutation AS DATE)                AS date_mutation, nom_commune
            FROM read_csv('{path}', header=true, all_varchar=true)
        ), logements AS (
            SELECT DISTINCT ON (id_mutation, type_local, surface, nombre_pieces) *
            FROM silver1
            WHERE nature_mutation = 'Vente' AND valeur_fonciere > 0
              AND type_local IN ('Maison', 'Appartement')
        ), uniques AS (
            -- same order as Spark: count the dwellings per sale first, filter the surface after
            SELECT * FROM logements
            QUALIFY count(*) OVER (PARTITION BY id_mutation) = 1
        ), ventes AS (
            SELECT code_commune, type_local, round(valeur_fonciere / surface, 2) AS prix_m2
            FROM uniques
            WHERE surface >= {SURFACE_MIN}
        )
        SELECT code_commune, type_local, count(*) AS nb_ventes, round(median(prix_m2), 2) AS prix_m2_median
        FROM ventes
        WHERE prix_m2 BETWEEN {PRIX_M2_MIN} AND {PRIX_M2_MAX}
        GROUP BY ALL HAVING count(*) >= {MIN_VENTES_COMMUNE}
        """).fetchall()

    return gold, startup, cores, con.close


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--engine", choices=["spark", "duckdb"], required=True)
    p.add_argument("--input", required=True)
    p.add_argument("--runs", type=int, default=3)
    p.add_argument("--output", default=None, help="write the gold rows to this CSV (to compare engines)")
    args = p.parse_args()

    gold, startup, cores, close = spark_engine() if args.engine == "spark" else duckdb_engine()

    times, rows = [], None
    for _ in range(args.runs):
        t0 = time.perf_counter()
        rows = gold(args.input)
        times.append(time.perf_counter() - t0)

    if args.output:
        with open(args.output, "w", newline="") as f:
            w = csv.writer(f)
            w.writerow(["code_commune", "type_local", "nb_ventes", "prix_m2_median"])
            w.writerows(sorted(rows, key=lambda r: (str(r[0]), str(r[1]))))

    # One line per run, easy to paste in the report
    print(f"RESULT engine={args.engine} parallelism={cores} startup_s={startup:.2f} "
          f"runs_s={[round(t, 2) for t in times]} best_s={min(times):.2f} "
          f"median_s={statistics.median(times):.2f} gold_rows={len(rows)}")
    close()


if __name__ == "__main__":
    main()
