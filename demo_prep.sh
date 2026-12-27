#!/bin/bash
# Starts the platform for the demo and switches off what the demo does not need (saves about 1.5 GB of RAM).
# Safe to run from any folder.
cd ~/trustplatform || exit 1
~/trustplatform/start.sh
docker compose -f docker-compose.infra.yml stop
until [ "$(curl -s -m 5 localhost:8080/health | grep -o '"healthy"' | wc -l)" -ge 2 ]; do echo "waiting for Airflow ..."; sleep 10; done
docker compose -f docker-compose.yaml stop airflow-triggerer
echo "waiting for the Airflow API to answer quickly ..."
code=000
for i in $(seq 1 30); do
  code=$(curl -s -o /dev/null -m 10 -w "%{http_code}" -u airflow:airflow "localhost:8080/api/v1/dags/orders_pipeline/dagRuns?limit=1")
  [ "$code" = "200" ] && break
  sleep 5
done
echo "Airflow API status: $code (200 is good)"
docker ps --format "table {{.Names}}\t{{.Status}}"
echo "READY for the demo. Only Airflow, Marquez and their databases should be listed above."
