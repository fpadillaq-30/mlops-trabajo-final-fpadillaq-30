"""Definiciones del Feature Store para el caso de fuga de clientes."""
from datetime import timedelta

from feast import Entity, FeatureView, Field, FileSource, ValueType
from feast.types import Float64, Int64

# Entidad: a quien describen las variables
cliente = Entity(
    name="cliente",
    join_keys=["cliente_id"],
    value_type=ValueType.INT64,
    description="Cliente de la empresa de servicios",
)

# Fuente: donde estan los valores historicos (almacen offline)
fuente_clientes = FileSource(
    name="fuente_variables_clientes",
    path="datos/variables_clientes.parquet",
    timestamp_field="event_timestamp",
)

# Feature View: grupo de variables con su fuente y su vigencia (TTL)
variables_cliente = FeatureView(
    name="variables_cliente",
    entities=[cliente],
    ttl=timedelta(days=730),
    owner="fpadilla",
    schema=[
        Field(name="reclamos_ultimos_90_dias", dtype=Int64),
        Field(name="cargo_mensual", dtype=Float64),
        Field(name="antiguedad_meses", dtype=Int64),
        Field(
            name="cargo_promedio_3m",
            dtype=Float64,
            description="Promedio movil del cargo mensual en los ultimos 3 registros historicos del cliente",
        ),
    ],
    source=fuente_clientes,
)