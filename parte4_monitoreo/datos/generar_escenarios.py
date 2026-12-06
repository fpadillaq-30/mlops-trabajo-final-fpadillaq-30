"""(Docente) Genera los tres escenarios de la sesion 5 a partir de datos/clientes.csv.

Cada escenario tiene 600 clientes en 4 semanas (150 por semana), con la fuga confirmada
60 dias despues (etiqueta madura). Con la misma semilla, el resultado es siempre el mismo.

  normal      los clientes se parecen a los del entrenamiento
  error_datos el CRM envia el cargo mensual en dolares en lugar de soles
  competidor  un competidor atrae a clientes de cargo alto y sin reclamos: sube el cargo
              (deriva de datos) y se van clientes que antes no se iban (deriva de concepto)
"""
from pathlib import Path

import numpy as np
import pandas as pd

RAIZ = Path(__file__).resolve().parent
SEMILLA = 2026


def base(semilla):
    clientes = pd.read_csv(RAIZ / "clientes.csv")
    muestra = clientes.sample(600, replace=True, random_state=semilla).reset_index(drop=True)
    muestra["cliente_id"] = range(50001, 50601)
    muestra["semana"] = np.repeat([1, 2, 3, 4], 150)
    return muestra


def normal():
    return base(SEMILLA)


def error_datos():
    d = base(SEMILLA + 1)
    d["cargo_mensual"] = (d["cargo_mensual"] / 3.75).round(2)   # dolares en lugar de soles
    return d


def competidor():
    d = base(SEMILLA + 2)
    azar = np.random.default_rng(SEMILLA)
    # Deriva de datos: una subida de precios lleva a mas clientes a tramos de cargo alto
    sube = azar.random(len(d)) < 0.5
    d.loc[sube, "cargo_mensual"] = (d.loc[sube, "cargo_mensual"] * 1.25).clip(upper=199).round(2)
    # Deriva de concepto: el competidor atrae a clientes de cargo alto aunque casi no tengan reclamos
    atraidos = (d["cargo_mensual"] > 100) & (d["reclamos_ultimo_anio"] <= 1)
    se_van = atraidos & (azar.random(len(d)) < 0.7)
    d.loc[se_van, "fuga"] = "si"
    return d


if __name__ == "__main__":
    columnas = ["cliente_id", "semana", "antiguedad_meses", "cargo_mensual", "reclamos_ultimo_anio",
                "contrato_anual", "region", "fuga"]
    for nombre, f in [("normal", normal), ("error_datos", error_datos), ("competidor", competidor)]:
        d = f()[columnas]
        d.to_csv(RAIZ / "escenarios" / f"{nombre}.csv", index=False)
        print(f"{nombre:<12} {len(d)} clientes   fuga {100 * (d.fuga == 'si').mean():.1f}%   cargo medio S/ {d.cargo_mensual.mean():.1f}")
