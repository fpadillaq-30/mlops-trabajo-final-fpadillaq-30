"""Laboratorio 2 - Obtiene los valores historicos: lo que se sabia en la fecha de prediccion."""
import warnings

warnings.filterwarnings("ignore")

import pandas as pd
from feast import FeatureStore

store = FeatureStore(repo_path=".")

# Ejemplos de entrenamiento: cada cliente con su fecha de prediccion
ejemplos = pd.DataFrame({
    "cliente_id": [1001, 1002, 1003, 1004, 1005],
    "event_timestamp": pd.to_datetime(["2026-08-15"] * 5, utc=True),
})

historico = store.get_historical_features(
    entity_df=ejemplos,
    features=[
        "variables_cliente:reclamos_ultimos_90_dias",
        "variables_cliente:cargo_mensual",
        "variables_cliente:antiguedad_meses",
    ],
).to_df()

historico = historico.sort_values("cliente_id").reset_index(drop=True)
historico["event_timestamp"] = historico["event_timestamp"].dt.strftime("%Y-%m-%d")
print("VALORES HISTORICOS (fecha de prediccion: 15/08/2026)")
print(historico.to_string(index=False))
historico.to_csv("resultado_historico.csv", index=False)
