#!/bin/bash
cd ~/trustplatform
docker compose -f docker-compose.yaml stop
docker compose -f docker-compose.infra.yml stop
docker stop marquez-web marquez-api marquez-db
echo "Everything stopped. Memory is free again."
