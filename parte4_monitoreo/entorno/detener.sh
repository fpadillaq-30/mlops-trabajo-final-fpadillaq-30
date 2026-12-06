#!/usr/bin/env bash
# Detiene MLflow, Airflow, la API, Prometheus y Grafana. Los modelos registrados y los registros se conservan.
ESTADO="$(cd "$(dirname "$0")" && pwd)/estado"
BASE="$(dirname "$(dirname "$ESTADO")")"
echo "Deteniendo servicios..."
for nombre in airflow mlflow; do
  archivo="$ESTADO/$nombre.pid"
  [ -f "$archivo" ] || continue
  pid=$(cat "$archivo")
  kill -TERM -- "-$pid" 2>/dev/null || kill -TERM "$pid" 2>/dev/null
  for _ in $(seq 20); do kill -0 "$pid" 2>/dev/null || break; sleep 0.5; done
  kill -KILL -- "-$pid" 2>/dev/null
  rm -f "$archivo"
  echo "  $nombre detenido"
done
pkill -f "$BASE/.venv/bin/" 2>/dev/null && echo "  api detenida"
pkill -f "http.server 8090" 2>/dev/null && echo "  visor de reportes detenido"
if command -v docker >/dev/null && docker info >/dev/null 2>&1; then
  (cd "$BASE/observabilidad" && docker compose down >/dev/null 2>&1) && echo "  prometheus y grafana detenidos"
fi
exit 0
