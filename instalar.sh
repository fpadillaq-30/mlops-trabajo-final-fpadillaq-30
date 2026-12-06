#!/usr/bin/env bash
# Instala todas las herramientas del trabajo final.
# Funciona en GitHub Codespaces, en Ubuntu sobre WSL (Windows) y en Linux. En macOS, con Python 3.12
# instalado (brew install python@3.12) y Docker Desktop.
#
# Uso:  bash instalar.sh jperez
#       (jperez = su identificador personal: minusculas, numeros o guion bajo, de 3 a 20 caracteres;
#        por ejemplo la inicial de su nombre y su apellido)
# Se puede ejecutar otra vez sin problema: solo instala lo que falta.
set -euo pipefail
BASE="$(cd "$(dirname "$0")" && pwd)"
cd "$BASE"

ok()    { printf "  [OK] %s\n" "$1"; }
aviso() { printf "  [!]  %s\n" "$1"; }
falla() { printf "  [X]  %s\n" "$1"; exit 1; }

echo "1/6 Identificador del participante y requisitos del computador"
ID="${1:-}"
if [ -z "$ID" ] && [ -s participante.txt ]; then ID="$(tr -d '[:space:]' < participante.txt)"; fi
if [ -z "$ID" ] && [ -t 0 ]; then read -r -p "  Escriba su identificador personal (por ejemplo jperez): " ID; fi
if [ -z "$ID" ] && [ -n "${GITHUB_USER:-}" ]; then ID="$(echo "$GITHUB_USER" | tr '[:upper:]-' '[:lower:]_')"; fi
ID="$(echo "$ID" | tr '[:upper:]' '[:lower:]')"
[[ "$ID" =~ ^[a-z0-9_]{3,20}$ ]] || falla "Identificador no valido: '$ID'. Use: bash instalar.sh jperez"
echo "$ID" > participante.txt
ok "Participante: $ID (guardado en participante.txt; nombra sus experimentos y su modelo)"
PY=""
for candidato in python3.12 python3.13 python3; do
  if command -v "$candidato" >/dev/null && "$candidato" -c 'import sys; sys.exit(0 if (3,12) <= sys.version_info[:2] <= (3,13) else 1)'; then
    PY="$candidato"; break
  fi
done
[ -n "$PY" ] || falla "Se necesita Python 3.12 o 3.13. En Ubuntu: sudo apt install -y python3.12 python3.12-venv"
"$PY" -m venv --help >/dev/null 2>&1 || falla "Falta el modulo venv. En Ubuntu: sudo apt install -y python3.12-venv"
ok "Python: $($PY --version)"
command -v git  >/dev/null || falla "Falta git. En Ubuntu: sudo apt install -y git"
ok "git: $(git --version | cut -d' ' -f3)"
command -v curl >/dev/null || falla "Falta curl. En Ubuntu: sudo apt install -y curl"
ok "curl"
DOCKER=no
if command -v docker >/dev/null && docker info >/dev/null 2>&1; then
  DOCKER=si; ok "Docker: $(docker version --format '{{.Server.Version}}')"
else
  aviso "Docker no responde: se necesita en las partes 3 (imagen de la API) y 4 (Prometheus y Grafana)."
  aviso "En WSL: instale Docker Desktop y active la integracion con Ubuntu. En Codespaces ya viene incluido."
fi
if [ ! -d .git ]; then
  git init -q -b main && ok "Repositorio Git creado (rama main)"
fi

instalar_entorno() {   # carpeta, archivo de requisitos, descripcion
  local carpeta=$1 requisitos=$2 descripcion=$3
  if [ ! -x "$carpeta/bin/python" ]; then "$PY" -m venv "$carpeta"; fi
  "$carpeta/bin/python" -m pip install --quiet --upgrade pip
  echo "  Instalando $descripcion (puede tardar varios minutos)..."
  "$carpeta/bin/python" -m pip install --quiet -r "$requisitos"
  ok "$carpeta listo"
}

echo "2/6 Entorno de datos (.venv-datos): pandas, DVC, Feast y Jupytext"
instalar_entorno .venv-datos requirements-datos.txt "las herramientas de datos"

echo "3/6 Entorno del ciclo (.venv-ciclo): MLflow, Optuna, Airflow, JupyterHub, FastAPI, pytest, Evidently"
instalar_entorno .venv-ciclo requirements-ciclo.txt "las herramientas del ciclo"

echo "4/6 Proxy de JupyterHub (configurable-http-proxy, con el Node.js del entorno)"
( cd parte2_modelos/entorno && PATH="$BASE/.venv-ciclo/bin:$PATH" npm install --silent --no-fund --no-audit )
ok "configurable-http-proxy instalado"

echo "5/6 Cada parte usa su entorno"
ln -sfn ../.venv-datos parte1_datos/.venv
for parte in parte2_modelos parte3_servicio parte4_monitoreo; do ln -sfn ../.venv-ciclo "$parte/.venv"; done
ok "parte1 -> .venv-datos; partes 2, 3 y 4 -> .venv-ciclo"

echo "6/6 Imagenes de Docker"
if [ "$DOCKER" = si ]; then
  for imagen in python:3.12-slim prom/prometheus:v3.13.5 grafana/grafana:13.2.0; do
    docker pull --quiet "$imagen" >/dev/null && ok "$imagen"
  done
else
  aviso "Se omiten: cuando Docker funcione, ejecute otra vez bash instalar.sh"
fi

echo
"$BASE/.venv-ciclo/bin/python" verificar_herramientas.py
