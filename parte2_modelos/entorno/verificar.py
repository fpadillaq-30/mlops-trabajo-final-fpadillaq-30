"""Verifica el entorno de la sesion 3: versiones, datos y los tres servicios.

Uso:  python entorno/verificar.py            (una sola revision)
      python entorno/verificar.py --esperar  (reintenta hasta 3 minutos)
"""
import hashlib
import json
import os
import sys
import time
import urllib.request
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path

BASE = Path(__file__).resolve().parents[1]
ESTADO = BASE / "entorno" / "estado"
HUELLA = "f74f4cec5c10682fc01ddd3cd35b5715"


def http_ok(url, texto=None):
    try:
        with urllib.request.urlopen(url, timeout=5) as r:
            cuerpo = r.read().decode(errors="ignore")
            return r.status == 200 and (texto is None or texto in cuerpo)
    except Exception:
        return False


def dag_cargado():
    """Pregunta a Airflow si el DAG entrenamiento_fuga esta cargado y activo."""
    try:
        clave = json.loads((ESTADO / "airflow" / "simple_auth_manager_passwords.json.generated").read_text())
        usuario, contrasena = next(iter(clave.items()))
        pedido = urllib.request.Request("http://localhost:8080/auth/token", method="POST",
                                        data=json.dumps({"username": usuario, "password": contrasena}).encode(),
                                        headers={"Content-Type": "application/json"})
        token = json.loads(urllib.request.urlopen(pedido, timeout=5).read())["access_token"]
        pedido = urllib.request.Request("http://localhost:8080/api/v2/dags/entrenamiento_fuga",
                                        headers={"Authorization": f"Bearer {token}"})
        dag = json.loads(urllib.request.urlopen(pedido, timeout=5).read())
        return not dag["is_paused"]
    except Exception:
        return False


def revisar():
    filas = []
    v = sys.version_info
    filas.append(("Python 3.12 o 3.13", f"{v.major}.{v.minor}.{v.micro}", (3, 12) <= v[:2] <= (3, 13)))
    for linea in (BASE / "requirements.txt").read_text().splitlines():
        if "==" not in linea or linea.startswith("#"):
            continue
        paquete, esperada = linea.split("==")
        try:
            instalada = version(paquete)
        except PackageNotFoundError:
            instalada = "no instalado"
        filas.append((paquete, instalada, instalada == esperada))
    datos = BASE / "datos" / "clientes.csv"
    huella = hashlib.md5(datos.read_bytes()).hexdigest() if datos.exists() else "no existe"
    filas.append(("Datos clientes.csv", huella[:8], huella == HUELLA))
    filas.append(("MLflow      http://localhost:5000", "", http_ok("http://localhost:5000/health", "OK")))
    filas.append(("Airflow     http://localhost:8080", "", http_ok("http://localhost:8080/api/v2/monitor/health")))
    filas.append(("DAG entrenamiento_fuga activo", "", dag_cargado()))
    filas.append(("JupyterHub  http://localhost:8000", "", http_ok("http://localhost:8000/hub/api", "version")))
    return filas


def main():
    limite = time.time() + (180 if "--esperar" in sys.argv else 0)
    while True:
        filas = revisar()
        if all(ok for *_, ok in filas) or time.time() > limite:
            break
        time.sleep(5)
    print()
    for nombre, valor, ok in filas:
        print(f"  [{'OK' if ok else 'X '}] {nombre:<38} {valor}")
    clave = ESTADO / "airflow" / "simple_auth_manager_passwords.json.generated"
    if clave.exists():
        usuario, contrasena = next(iter(json.loads(clave.read_text()).items()))
        print(f"\n  Airflow     usuario: {usuario}   contrasena: {contrasena}")
    archivo = Path(__file__).resolve().parents[2] / "participante.txt"
    usuario = archivo.read_text().strip() if archivo.exists() else "su identificador"
    print(f"  JupyterHub  usuario: {usuario}   contrasena: mlops2026")
    if os.environ.get("CODESPACE_NAME"):
        dominio = os.environ.get("GITHUB_CODESPACES_PORT_FORWARDING_DOMAIN", "app.github.dev")
        print("\n  Direcciones en el navegador (pestana PORTS de Codespaces):")
        for nombre, puerto in (("JupyterHub", 8000), ("MLflow", 5000), ("Airflow", 8080)):
            print(f"  {nombre:<11} https://{os.environ['CODESPACE_NAME']}-{puerto}.{dominio}")
    fallos = [n for n, _, ok in filas if not ok]
    print("\nENTORNO LISTO" if not fallos else f"\nREVISAR: {', '.join(fallos)}")
    sys.exit(1 if fallos else 0)


if __name__ == "__main__":
    os.chdir(BASE)
    main()
