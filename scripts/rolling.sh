#!/usr/bin/env bash
# In a fresh kind cluster: install the chart, replace the API while requests
# are flowing, and count the ones that failed.
set -euo pipefail
cd "$(dirname "$0")/.."
docker build -q -t city-records-watch:v1 .
docker tag city-records-watch:v1 city-records-watch:v2
kind load docker-image city-records-watch:v1 city-records-watch:v2
password=$(openssl rand -hex 12)
kubectl create secret generic city-records \
  --from-literal=POSTGRES_PASSWORD="$password" \
  --from-literal=DATABASE_URL="postgres://postgres:$password@postgres:5432/records?sslmode=disable"
drain=${DRAIN:-5s}
helm install crw deploy/chart --set image=city-records-watch:v1 --set api.drainDelay="$drain"
echo "drain delay $drain"
kubectl rollout status deploy/postgres --timeout=180s
kubectl rollout status deploy/api --timeout=180s
# Requests come from inside the cluster, through the Service, on new
# connections, so a pod that goes away early is noticed.
kubectl run loadgen --image=city-records-watch:v1 --restart=Never --command -- \
  loadgen -base http://api:8080 -paths /v1/changes,/v1/datasets -workers 8 -duration 90s -new-connections
kubectl wait --for=condition=Ready pod/loadgen --timeout=60s
sleep 15
helm upgrade crw deploy/chart --set image=city-records-watch:v2 --set api.drainDelay="$drain"
kubectl rollout status deploy/api --timeout=60s
echo "rolled to $(kubectl get deploy api -o jsonpath='{.spec.template.spec.containers[0].image}')"
kubectl wait --for=jsonpath='{.status.phase}'=Succeeded pod/loadgen --timeout=180s
kubectl logs loadgen | tee rolling.txt
