#!/bin/bash
echo "======================================"
echo "   CHECK PLATEFORME BIG DATA NYC FHV  "
echo "======================================"

check() {
  local name=$1; local cmd=$2
  echo -n "→ $name ... "
  if eval "$cmd" > /dev/null 2>&1; then
    echo "✓ OK"
  else
    echo "✗ ERREUR"
  fi
}

echo ""
echo "[1] DOCKER CONTAINERS"
docker compose -f ~/bigdata-nyc/docker-compose.yml ps --format "table {{.Name}}\t{{.Status}}"

echo ""
echo "[2] SERVICES RÉSEAU"
check "Kafka"                 "nc -z localhost 9092"
check "MinIO API"             "curl -sf http://localhost:9000/minio/health/live"
check "MinIO Console"         "curl -sf http://localhost:9001"
check "Hive Metastore"        "nc -z localhost 9083"
check "Trino"                 "curl -sf http://localhost:8080/v1/info"
check "OpenSearch"            "curl -sf http://localhost:9200"
check "OpenSearch Dashboards" "curl -sf http://localhost:5601/api/status"

echo ""
echo "[3] DONNÉES"
echo -n "→ Fichiers Parquet raw ... "
count=$(ls ~/bigdata-nyc/data/raw/*.parquet 2>/dev/null | wc -l)
echo "$count fichiers"

echo -n "→ Bucket MinIO nyc-fhv ... "
~/mc ls local/nyc-fhv > /dev/null 2>&1 && echo "✓ OK" || echo "✗ Vide ou absent"

echo -n "→ Documents OpenSearch ... "
n=$(curl -sf http://localhost:9200/nyc-fhv-trips/_count 2>/dev/null \
  | python3 -c "import sys,json; print(json.load(sys.stdin).get('count',0))" 2>/dev/null)
echo "${n:-0} documents"

echo ""
echo "[4] TOPIC KAFKA"
docker exec bigdata-nyc-kafka-1 \
  kafka-topics --bootstrap-server localhost:9092 --list 2>/dev/null \
  || echo "  (kafka non accessible)"

echo ""
echo "======================================"
echo "URLs d'accès :"
echo "  MinIO Console  → http://localhost:9001  (minioadmin/minioadmin)"
echo "  Trino UI       → http://localhost:8080"
echo "  Dashboards     → http://localhost:5601"
echo "  OpenSearch     → http://localhost:9200"
echo "======================================"
