#!/usr/bin/env bash
# Lance le pipeline Spark (bronze -> silver -> gold) puis la vérification DuckDB.
# A exécuter depuis le terminal du service vscode-pyspark d'Onyxia.
set -euo pipefail

BUCKET="${LAB_BUCKET_NAME:-user-a-dechirot-ece}"
PREFIX="bigdata_project"
SRC_DIR="$(cd "$(dirname "$0")" && pwd)"

# Si un profil AWS "default" existe (identifiants rafraichis a la main), on l'utilise ;
# sinon on garde les variables AWS_* injectees par Onyxia au demarrage du service.
if aws configure list-profiles 2>/dev/null | grep -qx default; then
    eval "$(aws configure export-credentials --profile default --format env)"
fi

echo "### $(date '+%Y-%m-%d %H:%M:%S') | namespace=${KUBERNETES_NAMESPACE:-?} | bucket=$BUCKET"

spark-submit --master "local[*]" \
  --conf "spark.hadoop.fs.s3a.endpoint=https://$AWS_S3_ENDPOINT" \
  --conf "spark.hadoop.fs.s3a.access.key=$AWS_ACCESS_KEY_ID" \
  --conf "spark.hadoop.fs.s3a.secret.key=$AWS_SECRET_ACCESS_KEY" \
  --conf "spark.hadoop.fs.s3a.session.token=$AWS_SESSION_TOKEN" \
  --conf "spark.hadoop.fs.s3a.aws.credentials.provider=org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider" \
  --conf "spark.hadoop.fs.s3a.path.style.access=true" \
  --conf "spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem" \
  "$SRC_DIR/dvf_pipeline.py" --bucket "$BUCKET" --prefix "$PREFIX" 2>&1 | grep -v -E " (INFO|WARN) "

echo "### $(date '+%Y-%m-%d %H:%M:%S') | verification independante DuckDB"
uv run --with duckdb python "$SRC_DIR/verify_duckdb.py" --root "s3://$BUCKET/$PREFIX"
