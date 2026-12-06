"""Envia a la API los clientes de un escenario, como lo haria el CRM durante una semana.

Cada consulta lleva la cabecera X-Escenario, para separar los escenarios en el tablero.
Uso:  python simulador/enviar_trafico.py --escenario normal
      python simulador/enviar_trafico.py --escenario competidor --pausa 0.05
"""
import argparse
import sys
import time
from pathlib import Path

import pandas as pd
import requests

RAIZ = Path(__file__).resolve().parents[1]


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--escenario", required=True, choices=["normal", "competidor", "error_datos"])
    p.add_argument("--url", default="http://localhost:8000")
    p.add_argument("--pausa", type=float, default=0.1, help="segundos entre consultas (por defecto 0.1)")
    a = p.parse_args()
    clientes = pd.read_csv(RAIZ / "datos" / "escenarios" / f"{a.escenario}.csv")
    sesion = requests.Session()
    sesion.headers["X-Escenario"] = a.escenario
    ofertas = errores = 0
    inicio = time.time()
    for i, c in enumerate(clientes.itertuples(), 1):
        r = sesion.post(f"{a.url}/predecir", timeout=10, json={
            "antiguedad_meses": int(c.antiguedad_meses), "cargo_mensual": float(c.cargo_mensual),
            "reclamos_ultimo_anio": int(c.reclamos_ultimo_anio), "contrato_anual": c.contrato_anual == "si"})
        if r.status_code == 200:
            ofertas += r.json()["ofrecer_retencion"]
        else:
            errores += 1
        if i % 100 == 0:
            print(f"  {i} consultas enviadas...")
        time.sleep(a.pausa)
    print(f"\nEscenario {a.escenario}: {len(clientes)} consultas en {time.time() - inicio:.0f} s, "
          f"{errores} con error, {100 * ofertas / max(1, len(clientes) - errores):.1f}% con oferta")
    sys.exit(1 if errores else 0)


if __name__ == "__main__":
    main()
