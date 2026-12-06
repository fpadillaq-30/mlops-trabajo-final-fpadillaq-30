#!/usr/bin/env bash
# Detiene los tres servicios. Los datos (corridas, modelos, ejecuciones) se conservan.
ESTADO="$(cd "$(dirname "$0")" && pwd)/estado"
echo "Deteniendo servicios..."
for nombre in jupyterhub-proxy jupyterhub airflow mlflow; do
  archivo="$ESTADO/$nombre.pid"
  [ -f "$archivo" ] || continue
  pid=$(cat "$archivo")
  kill -TERM -- "-$pid" 2>/dev/null || kill -TERM "$pid" 2>/dev/null
  for _ in $(seq 20); do kill -0 "$pid" 2>/dev/null || break; sleep 0.5; done
  kill -KILL -- "-$pid" 2>/dev/null; kill -KILL "$pid" 2>/dev/null
  rm -f "$archivo"
  [ "$nombre" != "jupyterhub-proxy" ] && echo "  $nombre detenido"
done
# procesos que hayan quedado huerfanos (proxy de JupyterHub, servidores de cuadernos)
BASE="$(dirname "$(dirname "$ESTADO")")"
pkill -f "$BASE/entorno/node_modules/.bin/configurable-http-proxy" 2>/dev/null
pkill -f "$BASE/.venv/bin/" 2>/dev/null
exit 0
