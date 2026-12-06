"""Laboratorio 2 - Consulta los valores actuales, como lo haria el servicio de prediccion."""
import warnings

warnings.filterwarnings("ignore")

import pandas as pd
from feast import FeatureStore

store = FeatureStore(repo_path=".")

actual = store.get_online_features(
    features=[
        "variables_cliente:reclamos_ultimos_90_dias",
        "variables_cliente:cargo_mensual",
        "variables_cliente:antiguedad_meses",
    ],
    entity_rows=[{"cliente_id": c} for c in [1001, 1002, 1003, 1004, 1005]],
).to_df()

print("VALORES ACTUALES (almacen online)")
print(actual.to_string(index=False))

try:
    historico = pd.read_csv("resultado_historico.csv")
    comparacion = historico[["cliente_id", "reclamos_ultimos_90_dias"]].merge(
        actual[["cliente_id", "reclamos_ultimos_90_dias"]], on="cliente_id", suffixes=("_historico", "_actual"))
    print()
    print("COMPARACION DE reclamos_ultimos_90_dias")
    print(comparacion.to_string(index=False))
except FileNotFoundError:
    print("Ejecuta primero paso2_historico.py para ver la comparacion.")
