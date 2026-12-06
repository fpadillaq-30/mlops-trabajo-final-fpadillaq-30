"""Laboratorio 1 - Corrige los errores del archivo de clientes y lo guarda en el mismo lugar."""
import pandas as pd

df = pd.read_csv("datos/clientes.csv")
antes = len(df)

df = df.drop_duplicates(subset="cliente_id", keep="first")           # duplicados
df["contrato_anual"] = df["contrato_anual"].replace({"Sí": "si", "SI": "si"})  # categorias
df = df[df["fuga"].isin(["si", "no"])]                               # sin etiqueta
df = df[~(df["cargo_mensual"] > 1000)]                               # valor atipico
df = df.dropna(subset=["cargo_mensual"])                             # cargos vacios
df = df.drop(columns=["motivo_baja"])                                # columna que revela la respuesta

df.to_csv("datos/clientes.csv", index=False)
print(f"Registros antes: {antes}")
print(f"Registros despues: {len(df)}")
print("Archivo corregido guardado en datos/clientes.csv")
