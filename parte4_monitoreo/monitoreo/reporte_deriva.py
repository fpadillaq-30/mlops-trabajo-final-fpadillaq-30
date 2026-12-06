"""Reporte de calidad y deriva de un escenario, con Evidently (laboratorio 1).

Compara los clientes que el simulador envio a la API (registro de predicciones) con los datos
con que se entreno el campeon, y guarda el reporte completo en reportes/deriva_<escenario>.html.
Uso:  python monitoreo/reporte_deriva.py --escenario competidor
"""
import argparse
import sys
from pathlib import Path

import pandas as pd

RAIZ = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ))
from monitoreo import vigilancia as v  # noqa: E402

REGISTRO = RAIZ / "entorno" / "estado" / "registros" / "predicciones.csv"


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--escenario", required=True, choices=["normal", "competidor", "error_datos"])
    a = p.parse_args()
    if not REGISTRO.exists():
        sys.exit("No hay registro de predicciones: primero envie trafico con simulador/enviar_trafico.py")
    registro = pd.read_csv(REGISTRO)
    actuales = registro[registro["escenario"] == a.escenario]
    if actuales.empty:
        sys.exit(f"El registro no tiene consultas del escenario {a.escenario}")
    X_act = actuales[v.VARIABLES].copy()
    X_act["contrato_anual"] = X_act["contrato_anual"].astype(str).str.lower().isin(["true", "1"]).astype(int)
    X_ref, *_ = v.referencia()
    destino = RAIZ / "reportes" / f"deriva_{a.escenario}.html"
    r = v.revisar_deriva(X_ref, X_act, html=destino)
    print(f"Escenario {a.escenario}: {len(X_act)} consultas registradas comparadas con {len(X_ref)} de referencia\n")
    print(f"{'Variable':<24}{'Medida':<34}{'Valor':>8}  Deriva")
    for col, d in r["variables"].items():
        print(f"{col:<24}{d['metodo']:<34}{d['valor']:>8}  {'SI' if d['deriva'] else 'no'}")
    print(f"\nPSI del cargo mensual (tramos de la presentacion): {r['psi_cargo']}")
    print(f"Reporte completo: {destino.relative_to(RAIZ)}")


if __name__ == "__main__":
    main()
