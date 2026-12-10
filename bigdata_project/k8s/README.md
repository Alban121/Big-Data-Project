# Kubernetes ingestion job

`ingest-job.yaml` runs the bronze ingestion inside the cluster instead of the VS Code terminal:
an init container downloads and unzips the DVF file, then an `aws-cli` container uploads it to
`s3://<bucket>/bigdata_project/bronze/dvf/2024/dvf_2024_23.csv`.

Run from `bigdata_project/` in the Onyxia `vscode-pyspark` service (`kubectl` already targets your namespace).

```bash
# 0. Check that the namespace quota leaves room for the Job (about 20m CPU / 96Mi requested)
kubectl describe resourcequota

# 1. Settings (ConfigMap) and temporary S3 credentials (Secret), taken from the service environment
kubectl create configmap dvf-ingest-config \
  --from-literal=LAB_BUCKET_NAME="$KUBERNETES_NAMESPACE" \
  --from-literal=AWS_ENDPOINT_URL="https://$AWS_S3_ENDPOINT" \
  --from-literal=AWS_DEFAULT_REGION="${AWS_DEFAULT_REGION:-us-east-1}" \
  --from-literal=DVF_URL="https://files.data.gouv.fr/geo-dvf/latest/csv/2024/departements/23.csv.gz" \
  --dry-run=client -o yaml | kubectl apply -f -
kubectl create secret generic dvf-s3-credentials \
  --from-literal=AWS_ACCESS_KEY_ID="$AWS_ACCESS_KEY_ID" \
  --from-literal=AWS_SECRET_ACCESS_KEY="$AWS_SECRET_ACCESS_KEY" \
  --from-literal=AWS_SESSION_TOKEN="$AWS_SESSION_TOKEN" \
  --dry-run=client -o yaml | kubectl apply -f -

# 2. Run the Job and wait for it
kubectl delete job dvf-ingest --ignore-not-found
kubectl apply -f k8s/ingest-job.yaml
kubectl wait --for=condition=complete job/dvf-ingest --timeout=300s

# 3. Evidence
kubectl get jobs,pods -l app=bigdata-project
kubectl logs job/dvf-ingest --all-containers --prefix
```

**Restart**: delete the Job and apply it again (step 2). The upload overwrites the same S3 object,
so running it twice gives the same bronze file.

**Credentials**: the Secret holds the temporary Onyxia credentials of the moment it was created.
They expire after a few hours (`InvalidAccessKeyId` / `ExpiredToken` in the `upload` logs): restart the
VS Code service to get new ones, then run step 1 again. In production, the Job would get its credentials
from its own service account (IAM role, Vault) instead of a Secret copied by hand.
