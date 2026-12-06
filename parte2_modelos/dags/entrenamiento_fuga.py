"""DAG de la sesion 3: ingesta -> validacion -> entrenamiento -> evaluacion -> registro.

El modelo solo se registra si supera al campeon actual en la evaluacion de promocion
(politica del laboratorio: otra organizacion podria registrar todos los candidatos).
"""
import os
import sys
from datetime import datetime
from pathlib import Path

from airflow.sdk import Param, dag, get_current_context, task

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from comun import fuga  # noqa: E402

MLFLOW_URI = os.environ.get("MLFLOW_TRACKING_URI", "http://localhost:5000")
try:
    PARTICIPANTE = fuga.participante()
except SystemExit:               # sin participante.txt el DAG igual carga; se escribe en el formulario
    PARTICIPANTE = "participante"


@dag(
    dag_id="entrenamiento_fuga",
    schedule=None,                # en produccion: "0 6 * * 1" (cada lunes a las 6:00)
    start_date=datetime(2026, 11, 1),
    catchup=False,
    default_args={"retries": 1},
    tags=["mlops", "sesion3"],
    params={
        "participante": Param(PARTICIPANTE, type="string", description="Identificador del participante (de participante.txt)"),
        "profundidad_max": Param(2, type="integer", minimum=1, maximum=15, description="Profundidad maxima que puede probar Optuna"),
        "n_pruebas": Param(5, type="integer", minimum=1, maximum=50, description="Numero de pruebas de Optuna"),
    },
)
def entrenamiento_fuga():

    @task
    def ingesta():
        df = fuga.cargar_datos()
        print(f"Registros cargados: {len(df)}")
        return len(df)

    @task
    def validacion(registros):
        fallas = fuga.validar(fuga.cargar_datos())
        if fallas:
            raise ValueError(f"La validacion fallo: {fallas}. No se entrena con datos malos.")
        print(f"Validacion correcta sobre {registros} registros")
        return True

    @task
    def entrenamiento(_validado):
        import mlflow
        import optuna
        from optuna_integration.mlflow import MLflowCallback

        p = get_current_context()["params"]
        mlflow.set_tracking_uri(MLFLOW_URI)
        experimento = f"pipeline_{p['participante']}"
        X_ent, X_val, _, y_ent, y_val, _ = fuga.dividir(fuga.cargar_datos())

        def objetivo(trial):
            prof = trial.suggest_int("profundidad", 1, p["profundidad_max"])
            hoja = trial.suggest_int("min_hoja", 5, 100)
            modelo = fuga.entrenar(X_ent, y_ent, prof, hoja)
            return fuga.metricas(modelo, X_val, y_val)["beneficio_neto"]

        callback = MLflowCallback(tracking_uri=MLFLOW_URI, metric_name="beneficio_validacion",
                                  create_experiment=True, mlflow_kwargs={"experiment_name": experimento})
        estudio = optuna.create_study(study_name=experimento, direction="maximize", sampler=optuna.samplers.TPESampler(seed=fuga.SEMILLA))
        estudio.optimize(objetivo, n_trials=p["n_pruebas"], callbacks=[callback])
        print(f"Mejores hiperparametros: {estudio.best_params}")
        return estudio.best_params

    @task
    def evaluacion(mejores):
        import mlflow
        import pandas as pd
        import hashlib
        import mlflow.sklearn
        from mlflow import MlflowClient

        p = get_current_context()["params"]
        mlflow.set_tracking_uri(MLFLOW_URI)
        nombre_modelo = f"modelo_fuga_{p['participante']}"
        X_ent, X_val, X_pru, y_ent, y_val, y_pru = fuga.dividir(fuga.cargar_datos())

        # el modelo final se entrena con entrenamiento + validacion
        modelo = fuga.entrenar(pd.concat([X_ent, X_val]), pd.concat([y_ent, y_val]), mejores["profundidad"], mejores["min_hoja"])
        nuevo = fuga.metricas(modelo, X_pru, y_pru)

        client = MlflowClient()
        try:
            version = client.get_model_version_by_alias(nombre_modelo, "champion")
            campeon_modelo = mlflow.sklearn.load_model(f"models:/{nombre_modelo}@champion")
            campeon = fuga.metricas(campeon_modelo, X_pru, y_pru)
            campeon_version = version.version
        except Exception:
            campeon, campeon_version = None, None

        supera = campeon is None or (
            nuevo["beneficio_neto"] > campeon["beneficio_neto"] and nuevo["sensibilidad"] >= campeon["sensibilidad"])

        mlflow.set_experiment(f"pipeline_{p['participante']}")
        with mlflow.start_run(run_name="evaluacion_candidato") as corrida:
            mlflow.log_params(mejores)
            mlflow.log_metrics({f"promocion_{k}": v for k, v in nuevo.items()})
            mlflow.set_tags({"version_datos": hashlib.md5(open(fuga.DATOS, "rb").read()).hexdigest(), "participante": p["participante"]})
            if campeon:
                mlflow.log_metric("campeon_beneficio_neto", campeon["beneficio_neto"])
            mlflow.set_tag("supera_al_campeon", str(supera))
            mlflow.sklearn.log_model(modelo, name="modelo", input_example=X_pru.head(3),
                                     skops_trusted_types=["sklearn.tree._tree.Tree"])
            run_id = corrida.info.run_id

        print(f"Candidato: {nuevo}")
        print(f"Campeon (version {campeon_version}): {campeon}")
        print("DECISION:", "registrar" if supera else "no registrar")
        return {"supera": supera, "run_id": run_id, "es_primero": campeon is None}

    @task.short_circuit
    def supera_al_campeon(resultado):
        return resultado["supera"]

    @task
    def registro(resultado):
        import mlflow
        from mlflow import MlflowClient

        p = get_current_context()["params"]
        mlflow.set_tracking_uri(MLFLOW_URI)
        nombre_modelo = f"modelo_fuga_{p['participante']}"
        version = mlflow.register_model(f"runs:/{resultado['run_id']}/modelo", nombre_modelo)
        alias = "champion" if resultado["es_primero"] else "challenger"
        MlflowClient().set_registered_model_alias(nombre_modelo, alias, version.version)
        print(f"Registrada la version {version.version} de {nombre_modelo} con alias {alias}")

    resultado = evaluacion(entrenamiento(validacion(ingesta())))
    supera_al_campeon(resultado) >> registro(resultado)


entrenamiento_fuga()
