#!/usr/bin/env bash
# Enciende los servicios de una parte del trabajo final y apaga los de las demas.
# Las partes 2, 3 y 4 usan los mismos puertos (MLflow 5000, Airflow 8080), por eso se trabaja una a la vez.
# Lo que cada parte registro (corridas, modelos, ejecuciones) se conserva al apagarla.
#
# Uso:  bash iniciar_parte.sh 1 | 2 | 3 | 4
#       bash iniciar_parte.sh detener      (apaga todo)
set -uo pipefail
BASE="$(cd "$(dirname "$0")" && pwd)"
PARTE="${1:-}"

apagar_todo() {
  for parte in parte2_modelos parte3_servicio parte4_monitoreo; do
    [ -d "$BASE/$parte/entorno/estado" ] && bash "$BASE/$parte/entorno/detener.sh" >/dev/null 2>&1
  done
  # Procesos que se inician a mano durante los laboratorios
  pkill -f "uvicorn app.main:app" 2>/dev/null
  pkill -f "http.server 8090" 2>/dev/null
  pkill -f "$BASE/.venv-ciclo/bin/jupyterhub-singleuser" 2>/dev/null
  if command -v docker >/dev/null && docker info >/dev/null 2>&1; then
    docker rm -f api-fuga >/dev/null 2>&1
  fi
  return 0
}

[ -x "$BASE/.venv-ciclo/bin/python" ] || { echo "Primero instale las herramientas: bash instalar.sh"; exit 1; }

case "$PARTE" in
  1)
    apagar_todo
    echo "La parte 1 no necesita servicios encendidos. En cada terminal:"
    echo "  cd parte1_datos/lab1_versionado      (actividad 1.1)"
    echo "  cd parte1_datos/lab2_feature_store   (actividad 1.2)"
    echo "  source ../.venv/bin/activate"
    echo "Para comprobar cada actividad: bash probar.sh 1.1  y  bash probar.sh 1.2"
    ;;
  2)
    apagar_todo
    echo "Parte 2 · JupyterHub (8000), MLflow (5000) y Airflow (8080)"
    bash "$BASE/parte2_modelos/entorno/iniciar.sh"
    ;;
  3)
    apagar_todo
    echo "Parte 3 · MLflow (5000) y Airflow (8080). La API (8000) se inicia durante la actividad 3.1"
    bash "$BASE/parte3_servicio/entorno/iniciar.sh"
    ;;
  4)
    apagar_todo
    echo "Parte 4 · MLflow (5000), Airflow (8080), Prometheus (9090) y Grafana (3000). La API (8000) se inicia en la actividad 4.1"
    bash "$BASE/parte4_monitoreo/entorno/iniciar.sh"
    ;;
  detener)
    apagar_todo
    echo "Servicios apagados. Lo registrado en cada parte se conserva."
    ;;
  *)
    echo "Uso: bash iniciar_parte.sh 1 | 2 | 3 | 4 | detener"; exit 1 ;;
esac
