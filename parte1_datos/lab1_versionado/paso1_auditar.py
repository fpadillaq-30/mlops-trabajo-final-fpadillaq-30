# ---
# jupyter:
#   jupytext:
#     cell_metadata_filter: -all
#     formats: ipynb,py:light
#     text_representation:
#       extension: .py
#       format_name: light
#       format_version: '1.5'
#       jupytext_version: 1.19.6
# ---

"""Laboratorio 1 - Mide la calidad del archivo de clientes y la compara con los umbrales."""
import pandas as pd

df = pd.read_csv("datos/clientes.csv")
total = len(df)

completitud = df["cargo_mensual"].notna().mean() * 100
unicos = (~df["cliente_id"].duplicated(keep=False)).mean() * 100
antiguedad_valida = df["antiguedad_meses"].between(0, 600).mean() * 100
etiquetas = df["fuga"].isin(["si", "no"]).mean() * 100
contrato_ok = df["contrato_anual"].isin(["si", "no"]).mean() * 100
reclamos_validos = (
    df["reclamos_ultimo_anio"].notna()
    & df["reclamos_ultimo_anio"].between(0, 10)
).mean() * 100
atipicos = int((df["cargo_mensual"] > 1000).sum())
columna_fuga = "motivo_baja" in df.columns

indicadores = [
    ("Completitud de cargo mensual", completitud, 98.0),
    ("Identificadores unicos", unicos, 100.0),
    ("Antiguedad valida", antiguedad_valida, 99.0),
    ("Etiquetas disponibles", etiquetas, 99.0),
    ("Contrato con valores permitidos", contrato_ok, 100.0),
    ("Rango valido de reclamos (0-10)", reclamos_validos, 98.0),
]

print(f"Registros en el archivo: {total}")
print()
print(f"{'Indicador':<34}{'Resultado':>10}{'Umbral':>10}   Evaluacion")
print("-" * 68)
aprobado = True
for nombre, valor, umbral in indicadores:
    cumple = valor >= umbral
    aprobado = aprobado and cumple
    print(f"{nombre:<34}{valor:>9.1f}%{umbral:>9.1f}%   {'Cumple' if cumple else 'NO CUMPLE'}")
print()
print(f"Cargos mensuales atipicos (mayores a 1000): {atipicos}")
print(f"Columna que revela la respuesta (motivo_baja): {'PRESENTE' if columna_fuga else 'no esta'}")
print()

fuera_rango_reclamos = df[
    df["reclamos_ultimo_anio"].isna()
    | ~df["reclamos_ultimo_anio"].between(0, 10)
]
print(f"Reclamos fuera de rango (0-10): {len(fuera_rango_reclamos)} registros")
if len(fuera_rango_reclamos) > 0:
    print(fuera_rango_reclamos[["cliente_id", "reclamos_ultimo_anio"]].head(10).to_string(index=False))
print()

print("Clientes por region (%):")
print((df["region"].value_counts(normalize=True) * 100).round(1).to_string())
print()
aprobado = aprobado and atipicos == 0 and not columna_fuga
print("DECISION SUGERIDA:", "APTO para entrenar" if aprobado else "NO APTO: corregir antes de entrenar")
