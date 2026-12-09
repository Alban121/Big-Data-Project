#!/usr/bin/env bash
# Benchmark Spark vs DuckDB on the same workload (bronze CSV -> gold medians per municipality).
# Run from bigdata_project/ in the vscode-pyspark service:
#   ./src/run_benchmark.sh            # real file, read from S3 (bronze)
#   ./src/run_benchmark.sh 100        # file 100 times larger, generated in data/ and read locally
set -euo pipefail

BUCKET="${LAB_BUCKET_NAME:-$KUBERNETES_NAMESPACE}"
SCALE="${1:-1}"
SRC_DIR="$(cd "$(dirname "$0")" && pwd)"
OUT="data/benchmark_x${SCALE}"
mkdir -p "$OUT"

if aws configure list-profiles 2>/dev/null | grep -qx default; then
    eval "$(aws configure export-credentials --profile default --format env)"
fi

if [ "$SCALE" = "1" ]; then
    INPUT_SPARK="s3a://$BUCKET/bigdata_project/bronze/dvf/2024/dvf_2024_23.csv"
    INPUT_DUCKDB="s3://$BUCKET/bigdata_project/bronze/dvf/2024/dvf_2024_23.csv"
else
    # The bigger file stays on the local disk of the service (not uploaded to the bucket)
    [ -f "data/dvf_x${SCALE}.csv" ] || python3 "$SRC_DIR/gen_scaled.py" data/dvf_2024_23.csv "data/dvf_x${SCALE}.csv" "$SCALE"
    INPUT_SPARK="file://$PWD/data/dvf_x${SCALE}.csv"
    INPUT_DUCKDB="$PWD/data/dvf_x${SCALE}.csv"
    ls -lh "data/dvf_x${SCALE}.csv"
fi

echo "### $(date '+%Y-%m-%d %H:%M:%S %Z') | namespace=${KUBERNETES_NAMESPACE:-?} | benchmark x${SCALE} | cpus=$(nproc)"

SPARK_CONF=(
  --conf "spark.hadoop.fs.s3a.endpoint=https://$AWS_S3_ENDPOINT"
  --conf "spark.hadoop.fs.s3a.access.key=$AWS_ACCESS_KEY_ID"
  --conf "spark.hadoop.fs.s3a.secret.key=$AWS_SECRET_ACCESS_KEY"
  --conf "spark.hadoop.fs.s3a.session.token=$AWS_SESSION_TOKEN"
  --conf "spark.hadoop.fs.s3a.aws.credentials.provider=org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider"
  --conf "spark.hadoop.fs.s3a.path.style.access=true"
  --conf "spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem"
)

# Total wall time of each command = startup (JVM / extensions) + all the runs
run() {
    local name="$1"; shift
    local t0 t1
    t0=$(date +%s.%N)
    "$@" 2>&1 | grep -E "^RESULT|Error|Exception" || true
    t1=$(date +%s.%N)
    echo "TOTAL $name wall_s=$(python3 -c "print(round($t1 - $t0, 2))")"
}

run duckdb uv run --with duckdb python "$SRC_DIR/benchmark.py" --engine duckdb \
    --input "$INPUT_DUCKDB" --output "$OUT/gold_duckdb.csv"
run spark_local_all spark-submit --master "local[*]" "${SPARK_CONF[@]}" "$SRC_DIR/benchmark.py" \
    --engine spark --input "$INPUT_SPARK" --output "$OUT/gold_spark_all.csv"
run spark_local_1 spark-submit --master "local[1]" "${SPARK_CONF[@]}" "$SRC_DIR/benchmark.py" \
    --engine spark --input "$INPUT_SPARK" --output "$OUT/gold_spark_1.csv"

# Same result on both engines? (1 cent tolerance, see verify_duckdb.py)
python3 - "$OUT" <<'EOF'
import csv, sys
out = sys.argv[1]
def load(name):
    with open(f"{out}/{name}") as f:
        return {(r["code_commune"], r["type_local"]): (int(r["nb_ventes"]), float(r["prix_m2_median"]))
                for r in csv.DictReader(f)}
d, s1, sa = load("gold_duckdb.csv"), load("gold_spark_1.csv"), load("gold_spark_all.csv")
for name, s in [("spark local[*]", sa), ("spark local[1]", s1)]:
    diff = [k for k in d.keys() | s.keys()
            if k not in d or k not in s or d[k][0] != s[k][0] or abs(d[k][1] - s[k][1]) > 0.01 + 1e-9]
    print(f"CHECK duckdb vs {name}: rows {len(d)} / {len(s)}, differences {len(diff)}")
EOF
