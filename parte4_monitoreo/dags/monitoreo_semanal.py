"""Monitoreo semanal del modelo de fuga, orquestado por Airflow (sesion 5, laboratorio 2).

cargar_datos -> revisar_calidad
    -> alerta_calidad                         (los datos estan mal: se corrige la fuente, no se reentrena)
    -> revisar_deriva -> revisar_desempeno -> diagnostico
         -> sin_alerta                        (nada fuera de umbral)
         -> alerta_vigilancia                 (deriva sin caida del desempeno: se vigila)
         -> alerta_degradacion -> reentrenar -> evaluar_retador
               -> conservar_campeon           (el retador no supera al campeon)
               -> decision_negocio (una persona decide en Airflow) -> aplicar_decision
                     -> preparar_canary       (el retador queda como challenger para la liberacion canary)
                     -> conservar_campeon
-> actualizar_ficha                           (siempre: la ficha del modelo registra lo que paso)

Los escenarios estan en datos/escenarios/<escenario>.csv: cuatro semanas de clientes con la fuga
confirmada a 60 dias (etiquetas maduras).
"""
import json
import os
import sys
from datetime import datetime, timedelta
from pathlib import Path

import pendulum
from airflow.providers.standard.operators.hitl import HITLOperator
from airflow.sdk import Param, dag, get_current_context, task

BASE = Path(__file__).resolve().parents[1]
MODELO = "modelo_fuga"
REPORTES = BASE / "reportes"


def preparar():
    """Deja disponibles los modulos del proyecto y la conexion a MLflow."""
    if str(BASE) not in sys.path:
        sys.path.insert(0, str(BASE))
    import mlflow
    mlflow.set_tracking_uri(os.environ.get("MLFLOW_TRACKING_URI", "http://localhost:5000"))
    return mlflow


def campeon():
    """Version y modelo con alias champion, y la sensibilidad con que se aprobo."""
    mlflow = preparar()
    import mlflow.sklearn
    from mlflow import MlflowClient
    c = MlflowClient()
    v = c.get_model_version_by_alias(MODELO, "champion")
    aprobada = c.get_run(v.run_id).data.metrics["promocion_sensibilidad"]
    return v.version, mlflow.sklearn.load_model(f"models:/{MODELO}/{v.version}"), aprobada


def escenario():
    return get_current_context()["params"]["escenario"]


@dag(
    dag_id="monitoreo_semanal",
    schedule=None,          # en una empresa: "@weekly"; en el laboratorio se ejecuta a mano
    start_date=pendulum.datetime(2026, 1, 1, tz="America/Lima"),
    catchup=False,
    tags=["sesion5", "monitoreo"],
    params={
        "escenario": Param("normal", type="string", enum=["normal", "error_datos", "competidor"],
                           description="Semana a revisar"),
    },
)
def monitoreo_semanal():

    @task
    def cargar_datos():
        preparar()
        from monitoreo import vigilancia as v
        df = v.cargar_escenario(escenario())
        print(f"Escenario {escenario()}: {len(df)} clientes en {df['semana'].nunique()} semanas, "
              f"fuga confirmada {100 * (df['fuga'] == 'si').mean():.1f}%")
        return {"escenario": escenario(), "clientes": len(df)}

    @task.branch
    def revisar_calidad(datos):
        preparar()
        from monitoreo import vigilancia as v
        r = v.revisar_calidad(v.cargar_escenario(datos["escenario"]))
        for clave, valor in r.items():
            if clave not in ("problemas", "ok"):
                print(f"  {clave:<36}{valor}")
        for p in r["problemas"]:
            print(f"  [X ] {p}")
        get_current_context()["ti"].xcom_push(key="calidad", value=r)
        return "revisar_deriva" if r["ok"] else "alerta_calidad"

    @task
    def alerta_calidad():
        r = get_current_context()["ti"].xcom_pull(task_ids="revisar_calidad", key="calidad")
        print("ALERTA DE CALIDAD: los datos de la semana no cumplen las reglas.")
        print("Accion: avisar al dueno de la fuente y corregir los datos. No se mide deriva ni se reentrena:")
        print("un modelo entrenado con datos erroneos aprenderia el error.")
        return {"tipo": "calidad", "detalle": "; ".join(r["problemas"])}

    @task
    def revisar_deriva():
        mlflow = preparar()
        from monitoreo import vigilancia as v
        nombre = escenario()
        version, modelo, _ = campeon()
        X_ref, *_ = v.referencia()
        X_act = v.como_x(v.cargar_escenario(nombre))
        html = REPORTES / f"deriva_dag_{nombre}.html"
        r = v.revisar_deriva(X_ref, X_act, modelo, html=html)
        for col, d in r["variables"].items():
            print(f"  {col:<24}{d['metodo']:<32}{d['valor']:>7}  {'DERIVA' if d['deriva'] else 'ok'}")
        print(f"  PSI del cargo: {r['psi_cargo']}   ofertas: {r['ofertas_ref_pct']}% en la referencia, "
              f"{r['ofertas_act_pct']}% esta semana")
        r["reporte"] = str(html.relative_to(BASE))
        return r

    @task
    def revisar_desempeno(deriva):
        preparar()
        from monitoreo import vigilancia as v
        version, modelo, aprobada = campeon()
        m = v.revisar_desempeno(modelo, v.cargar_escenario(escenario()), aprobada)
        print(f"Campeon version {version} con las etiquetas maduras de las 4 semanas:")
        print(f"  detecto {m['fugas_detectadas']} de {m['fugas_confirmadas']} clientes que se fueron")
        print(f"  sensibilidad {m['sensibilidad']} (aprobada con {aprobada}; caida {m['caida_sensibilidad']})")
        print(f"  precision {m['precision']}")
        m["version"] = version
        return m

    @task.branch
    def diagnostico(deriva, desempeno):
        """Primero el desempeno real; la deriva sola no basta para reentrenar."""
        if desempeno["degradado"]:
            return "alerta_degradacion"
        if deriva["con_deriva"]:
            return "alerta_vigilancia"
        return "sin_alerta"

    @task
    def sin_alerta():
        print("Semana sin alertas: calidad, deriva y desempeno dentro de los umbrales.")
        return {"tipo": "ninguna", "detalle": "Calidad, deriva y desempeno dentro de los umbrales"}

    @task
    def alerta_vigilancia(deriva):
        print(f"ALERTA DE VIGILANCIA: deriva en {', '.join(deriva['con_deriva'])}, pero el desempeno se mantiene.")
        print("Accion: revisar la causa con el negocio y adelantar la proxima revision. No se reentrena todavia.")
        return {"tipo": "vigilancia", "detalle": f"Deriva en {', '.join(deriva['con_deriva'])} sin caida del desempeno"}

    @task
    def alerta_degradacion(deriva, desempeno):
        detalle = (f"Sensibilidad {desempeno['sensibilidad']} frente a {desempeno['sensibilidad_aprobada']} aprobada; "
                   f"deriva en {', '.join(deriva['con_deriva']) or 'ninguna variable'}")
        print(f"ALERTA DE DEGRADACION: {detalle}")
        print("Accion: entrenar un retador con los datos etiquetados recientes.")
        return {"tipo": "degradacion", "detalle": detalle}

    @task
    def reentrenar():
        """Retador con la referencia y las semanas recientes, que pesan el triple.

        Semanas 1-2 para entrenar, semana 3 para elegir hiperparametros y semana 4 reservada:
        nunca se usa para entrenar ni para elegir, solo para comparar con el campeon."""
        mlflow = preparar()
        import mlflow.sklearn
        import numpy as np
        import pandas as pd
        from sklearn.tree import DecisionTreeClassifier
        from comun import fuga
        from monitoreo import vigilancia as v
        df = v.cargar_escenario(escenario())
        X_ref, y_ref, *_ = v.referencia()

        def juntar(semanas):
            parte = df[df["semana"].isin(semanas)]
            X = pd.concat([X_ref, v.como_x(parte)])
            y = pd.concat([y_ref, v.como_y(parte)])
            peso = np.r_[np.ones(len(X_ref)), np.full(len(parte), 3.0)]
            return X, y, peso

        X, y, peso = juntar([1, 2])
        sem3 = df[df["semana"] == 3]
        mejor = None
        for profundidad in range(2, 7):
            for hoja in (10, 20, 30, 40, 60):
                modelo = DecisionTreeClassifier(max_depth=profundidad, min_samples_leaf=hoja,
                                                random_state=fuga.SEMILLA).fit(X, y, sample_weight=peso)
                b = fuga.metricas(modelo, v.como_x(sem3), v.como_y(sem3))["beneficio_neto"]
                if mejor is None or b > mejor[0]:
                    mejor = (b, profundidad, hoja)
        _, profundidad, hoja = mejor
        print(f"Mejor combinacion en la semana 3: profundidad {profundidad}, hoja minima {hoja}")
        X, y, peso = juntar([1, 2, 3])
        modelo = DecisionTreeClassifier(max_depth=profundidad, min_samples_leaf=hoja,
                                             random_state=fuga.SEMILLA).fit(X, y, sample_weight=peso)
        sem4 = df[df["semana"] == 4]
        resultado = fuga.metricas(modelo, v.como_x(sem4), v.como_y(sem4))
        mlflow.set_experiment("monitoreo_fuga")
        with mlflow.start_run(run_name=f"retador_{escenario()}_p{profundidad}_h{hoja}") as run:
            mlflow.log_params({"profundidad": profundidad, "min_hoja": hoja, "peso_reciente": 3,
                               "datos": f"referencia + semanas 1-3 de {escenario()}"})
            mlflow.log_metrics({f"semana4_{k}": val for k, val in resultado.items()})
            # Metricas con el mismo nombre que las de los demas modelos, para comparar en el registro
            mlflow.log_metrics({f"promocion_{k}": val for k, val in resultado.items()})
            mlflow.set_tags({"origen": "monitoreo_semanal", "escenario": escenario()})
            mlflow.sklearn.log_model(modelo, name="modelo", input_example=v.como_x(sem4).head(3),
                                     skops_trusted_types=["sklearn.tree._tree.Tree"])
        return {"run_id": run.info.run_id, "profundidad": profundidad, "min_hoja": hoja, **resultado}

    @task.branch
    def evaluar_retador(retador):
        """Campeon y retador en la semana 4, que el retador no uso."""
        preparar()
        from comun import fuga
        from monitoreo import vigilancia as v
        version, modelo, _ = campeon()
        sem4 = v.cargar_escenario(escenario()).query("semana == 4")
        m = fuga.metricas(modelo, v.como_x(sem4), v.como_y(sem4))
        print(f"{'Semana 4':<22}{'Sensibilidad':>14}{'Beneficio':>14}")
        print(f"{'Campeon v' + version:<22}{m['sensibilidad']:>14}{m['beneficio_neto']:>14,}".replace(",", " "))
        print(f"{'Retador':<22}{retador['sensibilidad']:>14}{retador['beneficio_neto']:>14,}".replace(",", " "))
        comparacion = {"version_campeon": version, "campeon": m, "retador": retador}
        get_current_context()["ti"].xcom_push(key="comparacion", value=comparacion)
        if retador["beneficio_neto"] <= m["beneficio_neto"]:
            print("El retador no supera al campeon: no se registra.")
            return "conservar_campeon"
        mlflow = preparar()
        v_nueva = mlflow.register_model(f"runs:/{retador['run_id']}/modelo", MODELO).version
        from mlflow import MlflowClient
        c = MlflowClient()
        c.update_model_version(MODELO, v_nueva, description=f"Retador del monitoreo semanal ({escenario()})")
        c.set_model_version_tag(MODELO, v_nueva, "estado", "pendiente de aprobacion")
        comparacion["version_retador"] = v_nueva
        get_current_context()["ti"].xcom_push(key="comparacion", value=comparacion)
        print(f"El retador supera al campeon: registrado como version {v_nueva}, pendiente de aprobacion.")
        return "decision_negocio"

    decision_negocio = HITLOperator(
        task_id="decision_negocio",
        subject="¿Liberar el retador con canary o conservar el campeon?",
        body="Alerta de degradacion: {{ ti.xcom_pull(task_ids='alerta_degradacion')['detalle'] }}\n\n"
             "{% set c = ti.xcom_pull(task_ids='evaluar_retador', key='comparacion') %}"
             "Semana 4 (no usada para entrenar):\n"
             "- Campeon v{{ c['version_campeon'] }}: sensibilidad {{ c['campeon']['sensibilidad'] }}, "
             "beneficio S/ {{ c['campeon']['beneficio_neto'] }}\n"
             "- Retador v{{ c['version_retador'] }}: sensibilidad {{ c['retador']['sensibilidad'] }}, "
             "beneficio S/ {{ c['retador']['beneficio_neto'] }}\n\n"
             "Escriba su nombre y elija una opcion.",
        options=["Liberar con canary", "Conservar campeon"],
        params={"responsable": Param("", type="string", description="Nombre de quien decide")},
    )

    @task.branch
    def aplicar_decision():
        ti = get_current_context()["ti"]
        respuesta = ti.xcom_pull(task_ids="decision_negocio")
        opcion = respuesta["chosen_options"][0]
        nombre = respuesta["params_input"].get("responsable") or "sin nombre"
        ti.xcom_push(key="decision", value={"opcion": opcion, "responsable": nombre})
        print(f"{nombre} eligio: {opcion}")
        return "preparar_canary" if opcion == "Liberar con canary" else "conservar_campeon"

    @task
    def preparar_canary():
        """El retador queda como challenger: la liberacion sigue el canary de la sesion 4."""
        preparar()
        from mlflow import MlflowClient
        ti = get_current_context()["ti"]
        comparacion = ti.xcom_pull(task_ids="evaluar_retador", key="comparacion")
        decision = ti.xcom_pull(task_ids="aplicar_decision", key="decision")
        c = MlflowClient()
        v_nueva = comparacion["version_retador"]
        c.set_registered_model_alias(MODELO, "challenger", v_nueva)
        c.set_model_version_tag(MODELO, v_nueva, "estado", "aprobado para canary")
        c.set_model_version_tag(MODELO, v_nueva, "aprobado_por", decision["responsable"])
        print(f"Version {v_nueva} con alias challenger. Siguiente paso: liberacion canary (DAG de la sesion 4).")
        return {"tipo": "decision", "detalle": f"{decision['responsable']} aprobo liberar la version {v_nueva} con canary"}

    @task(trigger_rule="none_failed_min_one_success")
    def conservar_campeon():
        ti = get_current_context()["ti"]
        decision = ti.xcom_pull(task_ids="aplicar_decision", key="decision")
        comparacion = ti.xcom_pull(task_ids="evaluar_retador", key="comparacion")
        if decision:
            detalle = f"{decision['responsable']} decidio conservar el campeon v{comparacion['version_campeon']}"
        else:
            detalle = f"El retador no supero al campeon v{comparacion['version_campeon']} en la semana 4"
        print(detalle)
        return {"tipo": "decision", "detalle": detalle}

    @task(trigger_rule="none_failed_min_one_success")
    def actualizar_ficha():
        """Escribe la ficha del modelo y la deja en MLflow: descripcion, etiquetas y un run de monitoreo."""
        mlflow = preparar()
        from mlflow import MlflowClient
        ti = get_current_context()["ti"]
        nombre = escenario()
        calidad = ti.xcom_pull(task_ids="revisar_calidad", key="calidad") or {}
        deriva = ti.xcom_pull(task_ids="revisar_deriva")
        desempeno = ti.xcom_pull(task_ids="revisar_desempeno")
        eventos = [e for e in (ti.xcom_pull(task_ids=t) for t in
                   ("alerta_calidad", "sin_alerta", "alerta_vigilancia", "alerta_degradacion",
                    "preparar_canary", "conservar_campeon")) if e]
        c = MlflowClient()
        version = c.get_model_version_by_alias(MODELO, "champion").version
        try:
            anterior = c.get_model_version_by_alias(MODELO, "anterior").version
        except Exception:
            anterior = "sin version anterior"
        try:
            retador = c.get_model_version_by_alias(MODELO, "challenger").version
        except Exception:
            retador = None
        hoy = datetime.now()
        alerta = next((e["tipo"] for e in eventos if e["tipo"] != "decision"), "ninguna")
        revision = hoy + timedelta(days=7 if alerta in ("vigilancia", "degradacion") else 30)

        historial = ficha_anterior()
        historial.append(f"| {hoy:%Y-%m-%d %H:%M} | {nombre} | " + " · ".join(e["detalle"] for e in eventos) + " |")
        if desempeno:
            indicadores = (f"Sensibilidad {desempeno['sensibilidad']} (aprobada {desempeno['sensibilidad_aprobada']}; "
                           f"alerta si cae 0.08 o mas): detecto {desempeno['fugas_detectadas']} de "
                           f"{desempeno['fugas_confirmadas']} fugas · "
                           f"ofertas {deriva['ofertas_act_pct']}% (referencia {deriva['ofertas_ref_pct']}%)")
        else:
            indicadores = "No se midieron: la semana no paso la revision de calidad"
        texto = f"""# Ficha del modelo modelo_fuga

Actualizada por el DAG monitoreo_semanal el {hoy:%Y-%m-%d %H:%M}.

## 1. Proposito
Priorizar a quien ofrecer retencion en el CRM. No decide precios ni bajas de clientes.

## 2. Version y despliegue
Version en servicio: {version} (alias champion).{f" Retador aprobado para canary: version {retador}." if retador else ""}

## 3. Datos y evaluacion
Entrenado con clientes.csv (version de datos f74f4cec), division fija con semilla 42.
Evaluado en el conjunto de promocion (15%) que no se uso para entrenar ni para elegir.

## 4. Indicadores y umbrales
Ultima revision ({nombre}): {indicadores}.
Servicio: latencia p95 menor de 200 ms y menos de 5% de errores (Prometheus).

## 5. Limitaciones
No validado para clientes empresariales ni para regiones fuera de los datos de entrenamiento.

## 6. Historial
| Fecha | Semana revisada | Alertas y decisiones |
|---|---|---|
""" + "\n".join(historial) + f"""

## 7. Reversa y retiro
Volver a la version {anterior} (alias anterior) si el servicio o el negocio lo requieren.
Retirar el modelo si dos revisiones seguidas quedan bajo el umbral y el reentrenamiento no lo corrige.

## 8. Revision
Mensual, o antes si se dispara una alerta. Proxima revision: {revision:%Y-%m-%d}.
"""
        REPORTES.mkdir(exist_ok=True)
        archivo = REPORTES / "ficha_modelo_fuga.md"
        archivo.write_text(texto, encoding="utf-8")
        c.update_model_version(MODELO, version, description=texto[:4000])
        c.set_model_version_tag(MODELO, version, "ultima_revision", f"{hoy:%Y-%m-%d} ({nombre})")
        c.set_model_version_tag(MODELO, version, "ultima_alerta", alerta)
        c.set_model_version_tag(MODELO, version, "proxima_revision", f"{revision:%Y-%m-%d}")

        mlflow.set_experiment("monitoreo_fuga")
        with mlflow.start_run(run_name=f"revision_{nombre}_{hoy:%Y%m%d_%H%M}"):
            mlflow.set_tags({"escenario": nombre, "alerta": alerta, "version_campeon": version})
            if calidad:
                mlflow.log_metric("calidad_ok", int(calidad.get("ok", False)))
            if deriva:
                mlflow.log_metrics({"psi_cargo": deriva["psi_cargo"], "variables_con_deriva": len(deriva["con_deriva"]),
                                    "ofertas_pct": deriva["ofertas_act_pct"]})
                mlflow.log_artifact(str(BASE / deriva["reporte"]), "reportes")
            if desempeno:
                mlflow.log_metrics({"sensibilidad": desempeno["sensibilidad"],
                                    "caida_sensibilidad": desempeno["caida_sensibilidad"],
                                    "fugas_detectadas": desempeno["fugas_detectadas"],
                                    "fugas_confirmadas": desempeno["fugas_confirmadas"]})
            mlflow.log_artifact(str(archivo), "ficha")
        print(texto)

    def ficha_anterior():
        archivo = REPORTES / "ficha_modelo_fuga.md"
        if not archivo.exists():
            return []
        return [linea for linea in archivo.read_text(encoding="utf-8").splitlines()
                if linea.startswith("| 20")]

    datos = cargar_datos()
    calidad = revisar_calidad(datos)
    deriva = revisar_deriva()
    desempeno = revisar_desempeno(deriva)
    camino = diagnostico(deriva, desempeno)
    a_calidad = alerta_calidad()
    calidad >> [deriva, a_calidad]
    sin = sin_alerta()
    vig = alerta_vigilancia(deriva)
    deg = alerta_degradacion(deriva, desempeno)
    camino >> [sin, vig, deg]
    retador = reentrenar()
    deg >> retador
    evaluacion = evaluar_retador(retador)
    conservar = conservar_campeon()
    decision = aplicar_decision()
    canary = preparar_canary()
    evaluacion >> [decision_negocio, conservar]
    decision_negocio >> decision >> [canary, conservar]
    [a_calidad, sin, vig, canary, conservar] >> actualizar_ficha()


monitoreo_semanal()
