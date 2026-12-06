"""Funciones de vigilancia del modelo de fuga (sesion 5).

Las usan el reporte de deriva del laboratorio 1 y el DAG monitoreo_semanal del laboratorio 2,
para que ambos midan exactamente igual.

  revisar_calidad    nulos, rangos, esquema, categorias y duplicados
  revisar_deriva     deriva de cada variable con Evidently, PSI del cargo y deriva de predicciones
  revisar_desempeno  sensibilidad y beneficio con las etiquetas maduras (fuga confirmada a 60 dias)
"""
import sys
import warnings
from pathlib import Path

import numpy as np
import pandas as pd

RAIZ = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ))
from comun import fuga  # noqa: E402

warnings.filterwarnings("ignore")

VARIABLES = ["antiguedad_meses", "cargo_mensual", "reclamos_ultimo_anio", "contrato_anual"]
COLUMNAS = ["cliente_id", "semana", "antiguedad_meses", "cargo_mensual", "reclamos_ultimo_anio",
            "contrato_anual", "region", "fuga"]
RANGOS = {"antiguedad_meses": (0, 600), "cargo_mensual": (20, 200), "reclamos_ultimo_anio": (0, 20)}
CATEGORIAS = {"contrato_anual": {"si", "no"}}
TRAMOS_CARGO = [-np.inf, 60, 80, 100, 120, np.inf]   # los mismos tramos de la presentacion

# Umbrales del curso: son didacticos y cada empresa los fija con el negocio
UMBRAL_CALIDAD_PCT = 5.0        # nulos o fuera de rango por variable
UMBRAL_DERIVA = 0.1             # distancia que usa Evidently para cada variable
UMBRAL_CAIDA_SENSIBILIDAD = 0.08  # caida frente a la sensibilidad con que se aprobo el modelo


def cargar_escenario(nombre):
    return pd.read_csv(RAIZ / "datos" / "escenarios" / f"{nombre}.csv")


def referencia():
    """Los datos con que se entreno el campeon (entrenamiento + validacion de la sesion 3)."""
    X_ent, X_val, X_pro, y_ent, y_val, y_pro = fuga.dividir(fuga.cargar_datos())
    return pd.concat([X_ent, X_val]), pd.concat([y_ent, y_val]), X_pro, y_pro


def como_x(df):
    X = df[VARIABLES].copy()
    X["contrato_anual"] = (X["contrato_anual"] == "si").astype(int)
    return X


def como_y(df):
    return (df["fuga"] == "si").astype(int)


def revisar_calidad(df):
    faltan = [c for c in COLUMNAS if c not in df.columns]
    resultado = {"columnas_faltantes": faltan, "duplicados": int(df.duplicated(subset=["cliente_id", "semana"]).sum())}
    problemas = []
    if faltan:
        problemas.append(f"faltan columnas: {', '.join(faltan)}")
    for col in VARIABLES:
        if col not in df:
            continue
        nulos = 100 * df[col].isna().mean()
        resultado[f"{col}_nulos_pct"] = round(nulos, 1)
        if nulos > UMBRAL_CALIDAD_PCT:
            problemas.append(f"{col}: {nulos:.1f}% de nulos")
        if col in RANGOS:
            bajo, alto = RANGOS[col]
            fuera = 100 * (~df[col].dropna().between(bajo, alto)).mean()
            resultado[f"{col}_fuera_rango_pct"] = round(fuera, 1)
            if fuera > UMBRAL_CALIDAD_PCT:
                problemas.append(f"{col}: {fuera:.1f}% fuera del rango {bajo}-{alto}")
        if col in CATEGORIAS:
            nuevas = sorted(set(df[col].dropna()) - CATEGORIAS[col])
            if nuevas:
                problemas.append(f"{col}: categorias nuevas {nuevas}")
    if resultado["duplicados"]:
        problemas.append(f"{resultado['duplicados']} registros duplicados")
    resultado["problemas"] = problemas
    resultado["ok"] = not problemas
    return resultado


def psi(referencia_valores, actuales, tramos=TRAMOS_CARGO):
    p = pd.cut(actuales, tramos).value_counts(normalize=True, sort=False).clip(lower=1e-4)
    q = pd.cut(referencia_valores, tramos).value_counts(normalize=True, sort=False).clip(lower=1e-4)
    return float(((p - q) * np.log(p / q)).sum())


def revisar_deriva(X_ref, X_act, modelo=None, html=None):
    """Deriva de cada variable con Evidently. Si se indica html, guarda el reporte completo."""
    from evidently import DataDefinition, Dataset, Report
    from evidently.presets import DataDriftPreset, DataSummaryPreset
    definicion = DataDefinition(numerical_columns=["antiguedad_meses", "cargo_mensual", "reclamos_ultimo_anio"],
                                categorical_columns=["contrato_anual"])
    reporte = Report([DataDriftPreset(), DataSummaryPreset()])
    foto = reporte.run(Dataset.from_pandas(X_act, data_definition=definicion),
                       Dataset.from_pandas(X_ref, data_definition=definicion))
    if html:
        Path(html).parent.mkdir(parents=True, exist_ok=True)
        foto.save_html(str(html))
    variables = {}
    for m in foto.dict()["metrics"]:
        nombre = m["metric_name"]
        if nombre.startswith("ValueDrift("):
            col = nombre.split("column=")[1].split(",")[0]
            metodo = nombre.split("method=")[1].split(",threshold")[0]
            variables[col] = {"metodo": metodo, "valor": round(float(m["value"]), 3),
                              "deriva": float(m["value"]) >= UMBRAL_DERIVA}
    resultado = {"variables": variables, "con_deriva": [c for c, v in variables.items() if v["deriva"]],
                 "psi_cargo": round(psi(X_ref["cargo_mensual"], X_act["cargo_mensual"]), 3)}
    if modelo is not None:
        resultado["ofertas_ref_pct"] = round(100 * float((modelo.predict_proba(X_ref)[:, 1] >= fuga.UMBRAL).mean()), 1)
        resultado["ofertas_act_pct"] = round(100 * float((modelo.predict_proba(X_act)[:, 1] >= fuga.UMBRAL).mean()), 1)
    return resultado


def revisar_desempeno(modelo, df, sensibilidad_aprobada):
    X, y = como_x(df), como_y(df)
    m = fuga.metricas(modelo, X, y)
    m["fugas_confirmadas"] = int(y.sum())
    m["fugas_detectadas"] = int(((modelo.predict_proba(X)[:, 1] >= fuga.UMBRAL) & (y == 1)).sum())
    m["sensibilidad_aprobada"] = sensibilidad_aprobada
    m["caida_sensibilidad"] = round(sensibilidad_aprobada - m["sensibilidad"], 4)
    m["degradado"] = m["caida_sensibilidad"] >= UMBRAL_CAIDA_SENSIBILIDAD
    return m
