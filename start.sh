#!/bin/bash
sudo service docker start
cd ~/marquez && ./docker/up.sh --db-port 5434 --no-search --detach
cd ~/trustplatform
docker compose -f docker-compose.infra.yml up -d
docker compose -f docker-compose.yaml up -d
echo "Started. Wait 3 minutes, then open localhost:8080 and localhost:3000"
