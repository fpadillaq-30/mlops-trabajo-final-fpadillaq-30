#!/usr/bin/env bash
# Inicia MLflow (puerto 5000), Airflow (8080) y JupyterHub (8000) en segundo plano.
set -e
BASE="$(cd "$(dirname "$0")/.." && pwd)"
ESTADO="$BASE/entorno/estado"
mkdir -p "$ESTADO/logs"
source "$BASE/.venv/bin/activate"

export MLFLOW_TRACKING_URI=http://localhost:5000 MLFLOW_DISABLE_AGENT_HINT=1
export AIRFLOW_HOME="$ESTADO/airflow"
export AIRFLOW__CORE__DAGS_FOLDER="$BASE/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION=False
export AIRFLOW__CORE__PARALLELISM=4          # pocas tareas a la vez: suficiente para un computador
export AIRFLOW__API__HOST=127.0.0.1         # Airflow solo responde en este computador
# Las tareas hablan con Airflow por la direccion interna, aunque la interfaz se publique en otra
export AIRFLOW__CORE__EXECUTION_API_SERVER_URL=http://localhost:8080/execution/

arrancar() {   # nombre, comando...
  local nombre=$1; shift
  if [ -f "$ESTADO/$nombre.pid" ] && kill -0 "$(cat "$ESTADO/$nombre.pid")" 2>/dev/null; then
    echo "  $nombre ya estaba activo"; return; fi
  if command -v setsid >/dev/null; then      # Linux y WSL
    setsid nohup "$@" > "$ESTADO/logs/$nombre.log" 2>&1 < /dev/null &
  else                                        # macOS no trae setsid
    nohup "$@" > "$ESTADO/logs/$nombre.log" 2>&1 < /dev/null &
  fi
  echo $! > "$ESTADO/$nombre.pid"
  echo "  $nombre iniciado (registro en entorno/estado/logs/$nombre.log)"
}

# En GitHub Codespaces cada puerto se publica en https://<codespace>-<puerto>.app.github.dev
# MLflow y Airflow deben aceptar esas direcciones, ademas de localhost.
MLFLOW_SEGURIDAD=()
if [ -n "${CODESPACE_NAME:-}" ]; then
  DOMINIO="${GITHUB_CODESPACES_PORT_FORWARDING_DOMAIN:-app.github.dev}"
  URL_MLFLOW="https://$CODESPACE_NAME-5000.$DOMINIO"
  MLFLOW_SEGURIDAD=(--allowed-hosts "$CODESPACE_NAME-5000.$DOMINIO,localhost,localhost:5000,127.0.0.1,127.0.0.1:5000"
                    --cors-allowed-origins "$URL_MLFLOW")
  export AIRFLOW__API__BASE_URL="https://$CODESPACE_NAME-8080.$DOMINIO"
fi

echo "Iniciando servicios..."
arrancar mlflow mlflow server --host 127.0.0.1 --port 5000 \
  --backend-store-uri "sqlite:///$ESTADO/mlflow.db" --artifacts-destination "$ESTADO/artefactos" "${MLFLOW_SEGURIDAD[@]}"
arrancar airflow airflow standalone
arrancar jupyterhub jupyterhub -f "$BASE/entorno/jupyterhub_config.py"

echo "Esperando a que respondan (puede tardar hasta 2 minutos la primera vez)..."
python "$BASE/entorno/verificar.py" --esperar
