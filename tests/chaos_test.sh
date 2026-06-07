#!/bin/bash
echo "======================================================================="
echo "CHAOS TEST RUNNING (V2 COMPOSE)..."
echo "======================================================================="

# Clear out any old running containers
docker compose down -v
docker compose build

# Boot up the cluster architecture
docker compose up -d
echo "Waiting 5 seconds for systems to generate RSA keypairs..."
sleep 5

# Fire the initial transaction entry payload
python src/client.py A

echo "Injecting Crash Fault: Halting node_2 and node_3..."
docker stop node_2 node_3

echo "Verifying resilience under crash threshold conditions..."
python src/client.py A

echo "Cluster logs:"
docker compose logs --tail=20

# Clean up environment state
docker compose down