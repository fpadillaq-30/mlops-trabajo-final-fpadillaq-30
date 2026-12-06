"""Verifica que todas las herramientas del trabajo final esten instaladas con la version esperada.

Uso:  python verificar_herramientas.py
No necesita que los servicios esten encendidos: solo revisa la instalacion.
"""
import json
import re
import shutil
import subprocess
import sys
from pathlib import Path

BASE = Path(__file__).resolve().parent
ENTORNOS = {".venv-datos": "requirements-datos.txt", ".venv-ciclo": "requirements-ciclo.txt"}
HERRAMIENTAS = [   # entorno, comando, nombre
    (".venv-datos", ["dvc", "--version"], "DVC"),
    (".venv-datos", ["feast", "version"], "Feast"),
    (".venv-datos", ["jupytext", "--version"], "Jupytext"),
    (".venv-ciclo", ["mlflow", "--version"], "MLflow"),
    (".venv-ciclo", ["airflow", "version"], "Apache Airflow"),
    (".venv-ciclo", ["jupyterhub", "--version"], "JupyterHub"),
    (".venv-ciclo", ["pytest", "--version"], "pytest"),
    (".venv-ciclo", ["uvicorn", "--version"], "Uvicorn"),
]


def ejecutar(comando):
    try:
        r = subprocess.run(comando, capture_output=True, text=True, timeout=120)
        salida = re.sub(r"\x1b\[[0-9;]*m", "", r.stdout or r.stderr).strip().splitlines()
        return r.returncode == 0, (salida[-1] if salida else "")[:60]
    except (OSError, subprocess.TimeoutExpired) as e:
        return False, str(e)[:60]


def paquetes(entorno, requisitos):
    """Compara las versiones instaladas en un entorno con las de su archivo de requisitos."""
    python = BASE / entorno / "bin" / "python"
    if not python.exists():
        return [(f"{entorno}", "no existe: ejecute bash instalar.sh", False)]
    esperadas = dict(l.strip().split("==") for l in (BASE / requisitos).read_text().splitlines()
                     if "==" in l and not l.startswith("#"))
    codigo = ("import json,sys\nfrom importlib.metadata import version\nr={}\n"
              "for p in sys.argv[1:]:\n  try: r[p]=version(p)\n  except Exception: r[p]='no instalado'\nprint(json.dumps(r))")
    r = subprocess.run([str(python), "-c", codigo, *esperadas], capture_output=True, text=True)
    instaladas = json.loads(r.stdout) if r.returncode == 0 else {}
    return [(f"{entorno}  {p}", instaladas.get(p, "?"), instaladas.get(p) == v) for p, v in esperadas.items()]


def main():
    filas = []
    for entorno, requisitos in ENTORNOS.items():
        filas += paquetes(entorno, requisitos)
    for entorno, comando, nombre in HERRAMIENTAS:
        ejecutable = BASE / entorno / "bin" / comando[0]
        ok, salida = ejecutar([str(ejecutable), *comando[1:]]) if ejecutable.exists() else (False, "no instalado")
        filas.append((f"Comando {nombre}", salida, ok))
    proxy = BASE / "parte2_modelos" / "entorno" / "node_modules" / ".bin" / "configurable-http-proxy"
    filas.append(("Proxy de JupyterHub", "instalado" if proxy.exists() else "falta: npm install", proxy.exists()))
    for parte, entorno in (("parte1_datos", ".venv-datos"), ("parte2_modelos", ".venv-ciclo"),
                           ("parte3_servicio", ".venv-ciclo"), ("parte4_monitoreo", ".venv-ciclo")):
        enlace = BASE / parte / ".venv"
        filas.append((f"Enlace {parte}/.venv", entorno, enlace.is_symlink() and enlace.resolve() == (BASE / entorno).resolve()))
    filas.append(("Comando git", *reversed(ejecutar(["git", "--version"]))))
    if shutil.which("docker"):
        ok, salida = ejecutar(["docker", "version", "--format", "{{.Server.Version}}"])
        filas.append(("Docker (servidor)", salida if ok else "no responde", ok))
        ok, salida = ejecutar(["docker", "compose", "version", "--short"])
        filas.append(("Docker Compose", salida, ok))
    else:
        filas.append(("Docker", "no instalado", False))

    for nombre, valor, ok in filas:
        print(f"  [{'OK' if ok else 'X '}] {nombre:<42} {valor}")
    fallos = [n for n, _, ok in filas if not ok]
    if not fallos:
        print("\nHERRAMIENTAS LISTAS. Siguiente paso: bash iniciar_parte.sh 1")
    else:
        print(f"\nREVISAR ({len(fallos)}): {', '.join(fallos)}")
        if all(n.startswith("Docker") for n in fallos):
            print("Sin Docker se pueden hacer las partes 1 y 2; las partes 3 y 4 lo necesitan.")
    sys.exit(1 if fallos else 0)


if __name__ == "__main__":
    main()
