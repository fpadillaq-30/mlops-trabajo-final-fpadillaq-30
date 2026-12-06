#!/usr/bin/env bash
# Comprueba los criterios de aceptacion de una actividad con el entorno que le corresponde.
# Uso:  bash probar.sh 1.1
#       bash probar.sh 2.1                (usa el identificador de participante.txt)
BASE="$(cd "$(dirname "$0")" && pwd)"
case "${1:-}" in
  1.*) ENTORNO="$BASE/.venv-datos" ;;
  *)   ENTORNO="$BASE/.venv-ciclo" ;;
esac
[ -x "$ENTORNO/bin/python" ] || { echo "Primero instale las herramientas: bash instalar.sh"; exit 1; }
export MLFLOW_DISABLE_AGENT_HINT=1
"$ENTORNO/bin/python" "$BASE/probar/actividad.py" "$@"
