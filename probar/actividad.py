"""Comprueba los criterios de aceptacion de una actividad del trabajo final.

Uso (desde la carpeta del repositorio):
  bash probar.sh 1.1                       calidad y versionado de datos
  bash probar.sh 1.2                       Feature Store con Feast
  bash probar.sh 2.1                       experimentos con MLflow y Optuna
  bash probar.sh 2.2                       pipeline con Airflow y Model Registry
  bash probar.sh 3.1                       API, contenedor y latencia
  bash probar.sh 3.2                       pruebas, CI/CD y canary
  bash probar.sh 4.1                       tablero del servicio y deriva
  bash probar.sh 4.2                       alertas, diagnostico, reentrenamiento y ficha

Cada linea muestra [OK], [X ] (falta o esta mal) o [..] (se revisa en el informe, no se puede comprobar
de forma automatica). Al final indica cuantos criterios se cumplen. La salida puede pegarse en el informe.
"""
import argparse
import json
import re
import shutil
import statistics
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

BASE = Path(__file__).resolve().parents[1]
MLFLOW = "http://localhost:5000"
AIRFLOW = "http://localhost:8080"
API = "http://localhost:8000"
CLIENTE = {"antiguedad_meses": 8, "cargo_mensual": 95.5, "reclamos_ultimo_anio": 3, "contrato_anual": False}

resultados = []


def anotar(estado, texto, detalle=""):
    resultados.append(estado)
    marca = {"ok": "OK", "x": "X ", "manual": ".."}[estado]
    print(f"  [{marca}] {texto}" + (f"  ->  {detalle}" if detalle else ""))


def verificar(condicion, texto, detalle="", si_falla=""):
    anotar("ok" if condicion else "x", texto, detalle if condicion else (si_falla or detalle))
    return condicion


def soles(valor):
    return "S/ " + f"{valor:,.0f}".replace(",", " ")


def titulo(texto):
    print(f"\n{texto}")


# ---------- utilidades ----------

def http(url, metodo="GET", datos=None, cabeceras=None, tiempo=10):
    """Devuelve (codigo, cuerpo como texto). Codigo 0 si no hay conexion."""
    cuerpo = json.dumps(datos).encode() if datos is not None else None
    pedido = urllib.request.Request(url, data=cuerpo, method=metodo,
                                    headers={"Content-Type": "application/json", **(cabeceras or {})})
    try:
        with urllib.request.urlopen(pedido, timeout=tiempo) as r:
            return r.status, r.read().decode(errors="ignore")
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode(errors="ignore")
    except Exception:
        return 0, ""


def http_json(url, **k):
    codigo, cuerpo = http(url, **k)
    try:
        return codigo, json.loads(cuerpo) if cuerpo else {}
    except json.JSONDecodeError:
        return codigo, {}


def comando(args, carpeta=BASE, tiempo=600):
    try:
        r = subprocess.run(args, cwd=carpeta, capture_output=True, text=True, timeout=tiempo)
        return r.returncode, r.stdout + r.stderr
    except (OSError, subprocess.TimeoutExpired) as e:
        return 1, str(e)


def git(*args):
    return comando(["git", *args])


def mlflow(ruta, **parametros):
    consulta = urllib.parse.urlencode(parametros)
    return http_json(f"{MLFLOW}/api/2.0/mlflow/{ruta}?{consulta}")


def mlflow_post(ruta, datos):
    return http_json(f"{MLFLOW}/api/2.0/mlflow/{ruta}", metodo="POST", datos=datos)


def corridas(experimento, filtro=""):
    codigo, exp = mlflow("experiments/get-by-name", experiment_name=experimento)
    if codigo != 200:
        return None
    filas, pagina = [], None
    while True:
        pedido = {"experiment_ids": [exp["experiment"]["experiment_id"]], "max_results": 500, "filter": filtro}
        if pagina:
            pedido["page_token"] = pagina
        _, r = mlflow_post("runs/search", pedido)
        filas += r.get("runs", [])
        pagina = r.get("next_page_token")
        if not pagina:
            return filas


def metrica(corrida, nombre):
    for m in corrida["data"].get("metrics", []):
        if m["key"] == nombre:
            return m["value"]
    return None


def etiqueta(corrida, nombre):
    for t in corrida["data"].get("tags", []):
        if t["key"] == nombre:
            return t["value"]
    return None


def versiones_modelo(nombre):
    _, r = mlflow("model-versions/search", filter=f"name='{nombre}'", max_results=200)
    return r.get("model_versions", [])


def version_por_alias(nombre, alias):
    codigo, r = mlflow("registered-models/alias", name=nombre, alias=alias)
    return r.get("model_version") if codigo == 200 else None


class Airflow:
    """Consulta la API de Airflow 3 con el usuario que genera airflow standalone en cada parte."""

    def __init__(self, parte):
        self.token = None
        clave = BASE / parte / "entorno" / "estado" / "airflow" / "simple_auth_manager_passwords.json.generated"
        try:
            usuario, contrasena = next(iter(json.loads(clave.read_text()).items()))
            _, r = http_json(f"{AIRFLOW}/auth/token", metodo="POST",
                             datos={"username": usuario, "password": contrasena})
            self.token = r.get("access_token")
        except Exception:
            pass

    def get(self, ruta):
        _, r = http_json(f"{AIRFLOW}/api/v2/{ruta}", cabeceras={"Authorization": f"Bearer {self.token}"})
        return r

    def ejecuciones(self, dag):
        return self.get(f"dags/{dag}/dagRuns?limit=100&order_by=-logical_date").get("dag_runs", [])

    def tareas(self, dag, ejecucion):
        datos = self.get(f"dags/{dag}/dagRuns/{urllib.parse.quote(ejecucion, safe='')}/taskInstances?limit=100")
        return {t["task_id"]: t["state"] for t in datos.get("task_instances", [])}


def servicio_activo(url, nombre, como_iniciar):
    codigo, _ = http(url)
    return verificar(codigo == 200, f"{nombre} responde en {url.split('/api')[0].split('/health')[0]}",
                     si_falla=f"no responde: {como_iniciar}")


# ---------- parte 1 ----------

def actividad_1_1(_):
    lab = BASE / "parte1_datos" / "lab1_versionado"
    puntero = "parte1_datos/lab1_versionado/datos/clientes.csv.dvc"
    titulo("Actividad 1.1 · Calidad y versionado de datos")
    verificar((lab / ".dvc").is_dir(), "DVC inicializado en lab1_versionado",
              si_falla="ejecute en esa carpeta: dvc init --subdir")
    codigo, _ = git("ls-files", "--error-unmatch", puntero)
    verificar(codigo == 0, "El puntero clientes.csv.dvc esta en Git", si_falla="dvc add datos/clientes.csv y git add del .dvc")
    codigo, _ = git("ls-files", "--error-unmatch", "parte1_datos/lab1_versionado/datos/clientes.csv")
    verificar(codigo != 0, "El archivo clientes.csv NO esta en Git (solo su puntero)",
              si_falla="git rm --cached datos/clientes.csv: los datos van al remoto de DVC")
    _, salida = git("log", "--format=%h", "--", puntero)
    confirmaciones = salida.split()
    huellas = []
    for c in confirmaciones:
        _, contenido = git("show", f"{c}:{puntero}")
        m = re.search(r"md5:\s*([0-9a-f]{32})", contenido)
        if m and m.group(1) not in huellas:
            huellas.append(m.group(1))
    verificar(len(huellas) >= 2, "Al menos dos versiones de los datos en el historial",
              f"{len(confirmaciones)} confirmaciones, {len(huellas)} versiones distintas",
              f"hay {len(huellas)} version(es): registre la original y la corregida")
    remoto = None
    configuracion = lab / ".dvc" / "config"
    if configuracion.exists():
        texto = configuracion.read_text()
        defecto = re.search(r"remote\s*=\s*(\S+)", texto)
        if defecto:
            m = re.search(rf"\['remote \"{re.escape(defecto.group(1))}\"'\]\s*url\s*=\s*(\S+)", texto)
            if m:
                remoto = Path(m.group(1)).expanduser()
                remoto = remoto if remoto.is_absolute() else (lab / ".dvc" / remoto).resolve()
    if verificar(remoto is not None, "Remoto de DVC configurado por defecto", str(remoto),
                 "dvc remote add -d almacen <carpeta>"):
        en_remoto = [h for h in huellas if (remoto / "files" / "md5" / h[:2] / h[2:]).exists()]
        verificar(huellas and len(en_remoto) == len(huellas), "Todas las versiones estan en el remoto (dvc push)",
                  f"{len(en_remoto)} de {len(huellas)}", f"{len(en_remoto)} de {len(huellas)}: ejecute dvc push")
    codigo, salida = comando([sys.executable, "paso1_auditar.py"], carpeta=lab)
    verificar(codigo == 0 and "APTO para entrenar" in salida and "NO APTO" not in salida,
              "La version actual de los datos es APTA para entrenar", si_falla="la auditoria no aprueba el archivo actual")
    reglas = len(re.findall(r"(Cumple|NO CUMPLE)\s*$", salida, re.M))
    verificar(reglas >= 6, "Ampliacion: regla de calidad nueva en la auditoria", f"{reglas} reglas",
              f"{reglas} reglas: agregue una regla propia a paso1_auditar.py")
    cuadernos = list(lab.glob("*.ipynb"))
    emparejado = any("jupytext" in c.read_text(errors="ignore") for c in cuadernos)
    verificar(emparejado, "Cuaderno emparejado con Jupytext", ", ".join(c.name for c in cuadernos),
              "jupytext --set-formats ipynb,py:percent paso1_auditar.ipynb")
    codigo, salida = git("remote", "get-url", "origin")
    verificar(codigo == 0 and "github.com" in salida, "Repositorio conectado a GitHub", salida.strip(),
              "git remote add origin https://github.com/USUARIO/REPO.git")
    anotar("manual", "Pull request revisado por el rol de negocio: enlace en el informe")
    anotar("manual", "Tabla de indicadores con la decision firmada: en el informe")


def actividad_1_2(_):
    lab = BASE / "parte1_datos" / "lab2_feature_store"
    titulo("Actividad 1.2 · Feature Store con Feast")
    try:
        import warnings
        warnings.filterwarnings("ignore")
        from feast import FeatureStore
    except ImportError:
        anotar("x", "Feast no esta instalado en este entorno", "use bash probar.sh 1.2 (entorno .venv-datos)")
        return
    if not verificar((lab / "datos" / "registry.db").exists(), "Definiciones registradas (feast apply)",
                     si_falla="en lab2_feature_store: feast apply"):
        return
    store = FeatureStore(repo_path=str(lab))
    try:
        vista = store.get_feature_view("variables_cliente")
    except Exception as e:
        anotar("x", "Feature View variables_cliente", str(e)[:80])
        return
    nombres = [f.name for f in vista.features]
    verificar(True, "Feature View variables_cliente registrada", ", ".join(nombres))
    nuevas = [n for n in nombres if n not in ("reclamos_ultimos_90_dias", "cargo_mensual", "antiguedad_meses")]
    verificar(bool(nuevas), "Ampliacion: variable nueva en la Feature View", ", ".join(nuevas),
              "agregue un Field nuevo en definiciones.py y vuelva a ejecutar feast apply")
    documentada = bool(vista.owner) or all(f.description for f in vista.features if f.name in nuevas) and bool(nuevas)
    verificar(documentada, "La variable nueva tiene dueno o descripcion", vista.owner or "",
              "use owner= en la FeatureView o description= en el Field")
    verificar((lab / "resultado_historico.csv").exists(), "Conjunto historico obtenido (get_historical_features)",
              si_falla="python paso2_historico.py")
    try:
        actual = store.get_online_features(features=[f"variables_cliente:{n}" for n in nombres],
                                           entity_rows=[{"cliente_id": 1001}]).to_dict()
        valores = {n: actual.get(n, [None])[0] for n in nombres}
        verificar(all(v is not None for v in valores.values()), "Valores actuales en el almacen online (materialize)",
                  f"cliente 1001: {valores}", "feast materialize-incremental <fecha de hoy>")
    except Exception as e:
        anotar("x", "Consulta al almacen online", str(e)[:100])
    anotar("manual", "Comparacion del valor historico y actual con su explicacion: en el informe")


# ---------- parte 2 ----------

def actividad_2_1(a):
    titulo(f"Actividad 2.1 · Experimentos con MLflow y Optuna (participante {a.participante})")
    if not servicio_activo(f"{MLFLOW}/health", "MLflow", "bash iniciar_parte.sh 2"):
        return
    filas = corridas(f"lab1_{a.participante}")
    if not verificar(filas is not None, f"Experimento lab1_{a.participante} en MLflow",
                     si_falla="ejecute el cuaderno lab1_experimentos (lee participante.txt)"):
        return
    base = [f for f in filas if etiqueta(f, "tipo") == "linea_base"]
    optuna = [f for f in filas if etiqueta(f, "tipo") == "optuna"]
    verificar(bool(base), "Linea base registrada",
              f"beneficio {soles(metrica(base[0], 'beneficio_neto'))} (referencia S/ 6 780)" if base else "")
    verificar(len(optuna) >= 30, "Estudio de Optuna con al menos 30 pruebas", f"{len(optuna)} pruebas")
    if optuna:
        mejor = max(optuna, key=lambda f: metrica(f, "beneficio_neto") or float("-inf"))
        anotar("ok", "Mejor prueba de Optuna", f"{soles(metrica(mejor, 'beneficio_neto'))} (referencia S/ 49 140), "
               f"corrida {mejor['info']['run_id'][:8]}")
    verificar(all(etiqueta(f, "version_datos") for f in base + optuna) and bool(base + optuna),
              "Cada corrida guarda la version de los datos")
    sensibilidad = corridas(f"sensibilidad_{a.participante}")
    verificar(bool(sensibilidad), f"Ampliacion: experimento sensibilidad_{a.participante} (oferta de S/ 120)",
              f"{len(sensibilidad or [])} corridas", "registre el analisis en ese experimento")
    anotar("manual", "Justificacion de la corrida elegida frente a la de mayor exactitud: en el informe")


def actividad_2_2(a):
    titulo(f"Actividad 2.2 · Pipeline con Airflow y Model Registry (participante {a.participante})")
    if not servicio_activo(f"{MLFLOW}/health", "MLflow", "bash iniciar_parte.sh 2"):
        return
    servicio_activo(f"{AIRFLOW}/api/v2/monitor/health", "Airflow", "bash iniciar_parte.sh 2")
    af = Airflow("parte2_modelos")
    if verificar(af.token is not None, "Sesion en Airflow", si_falla="no se pudo iniciar sesion"):
        ejecuciones = af.ejecuciones("entrenamiento_fuga")
        exitosas = [e for e in ejecuciones if e["state"] == "success"]
        verificar(len(exitosas) >= 3, "Tres o mas ejecuciones exitosas de entrenamiento_fuga", f"{len(exitosas)}")
        omitida = any(af.tareas("entrenamiento_fuga", e["dag_run_id"]).get("registro") == "skipped" for e in exitosas)
        verificar(omitida, "Una ejecucion con la tarea registro omitida (no supero al campeon)",
                  si_falla="ejecute el DAG con la configuracion peor: profundidad 1, 3 pruebas")
    nombre = f"modelo_fuga_{a.participante}"
    versiones = versiones_modelo(nombre)
    verificar(len(versiones) >= 2, f"{nombre} con dos o mas versiones", f"{len(versiones)} versiones")
    campeon = version_por_alias(nombre, "champion")
    if verificar(campeon is not None, "Alias champion asignado", f"version {campeon['version']}" if campeon else ""):
        etiquetas = {t["key"]: t["value"] for t in campeon.get("tags", [])}
        verificar(bool(etiquetas.get("aprobado_por")), "La version campeona tiene aprobado_por (promocion aprobada)",
                  etiquetas.get("aprobado_por", ""), "ejecute lab2_promover con APROBADO = True y el nombre")
    anotar("manual", "Decision de promocion justificada por el rol de negocio: en el informe")


# ---------- parte 3 ----------

def actividad_3_1(_):
    titulo("Actividad 3.1 · API del modelo campeon")
    codigo, salud = http_json(f"{API}/salud")
    if not verificar(codigo == 200, "GET /salud responde",
                     si_falla="inicie la API: cd parte3_servicio && source .venv/bin/activate && uvicorn app.main:app --port 8000"):
        return
    _, info = http_json(f"{API}/info")
    verificar(bool(info.get("version_campeon")), "GET /info muestra la version del campeon",
              f"modelo {info.get('modelo')} version {info.get('version_campeon')}")
    codigo, r = http_json(f"{API}/predecir", metodo="POST", datos=CLIENTE)
    verificar(codigo == 200 and {"probabilidad_fuga", "ofrecer_retencion", "version_modelo"} <= set(r),
              "POST /predecir devuelve probabilidad, decision y version", json.dumps(r))
    codigo, r = http_json(f"{API}/predecir", metodo="POST", datos={**CLIENTE, "antiguedad_meses": -5})
    verificar(codigo == 422, "Un dato invalido devuelve el error 422", f"codigo {codigo}")
    tiempos = []
    for _ in range(100):
        inicio = time.perf_counter()
        http(f"{API}/predecir", metodo="POST", datos=CLIENTE)
        tiempos.append((time.perf_counter() - inicio) * 1000)
    tiempos.sort()
    p95 = tiempos[94]
    verificar(p95 < 200, "Latencia p95 de 100 consultas bajo 200 ms",
              f"p95 {p95:.1f} ms, mediana {statistics.median(tiempos):.1f} ms")
    codigo, _ = comando(["docker", "info"]) if shutil.which("docker") else (1, "")
    if not verificar(codigo == 0, "Docker responde", si_falla="Docker no esta instalado o no esta encendido"):
        return
    _, imagenes = comando(["docker", "images", "api-fuga", "--format", "{{.Tag}}"])
    etiquetas = [t for t in imagenes.split() if t and t != "<none>"]
    verificar(any(t != "latest" for t in etiquetas), "Imagen api-fuga con etiqueta de version",
              ", ".join(etiquetas), "docker build -t api-fuga:1.0.0 .")
    _, contenedores = comando(["docker", "ps", "--format", "{{.Image}} {{.Names}}"])
    activo = [c for c in contenedores.splitlines() if c.startswith("api-fuga:")]
    verificar(bool(activo), "Contenedor de la API en ejecucion (las pruebas anteriores fueron contra el contenedor)",
              activo[0] if activo else "", "detenga uvicorn y ejecute docker run -d --name api-fuga --network host "
              "-e MLFLOW_TRACKING_URI=http://localhost:5000 api-fuga:1.0.0; luego repita bash probar.sh 3.1")


def actividad_3_2(_):
    titulo("Actividad 3.2 · Pruebas, CI/CD y canary con Airflow")
    carpeta = BASE / "parte3_servicio"
    codigo, salida = comando([sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider"], carpeta=carpeta)
    pasaron = re.search(r"(\d+) passed", salida)
    fallaron = re.search(r"(\d+) failed", salida)
    n = int(pasaron.group(1)) if pasaron else 0
    verificar(codigo == 0, "pytest termina en verde", f"{n} pruebas aprobadas",
              f"{fallaron.group(1) if fallaron else '?'} pruebas fallan")
    verificar(n >= 13, "Ampliacion: prueba nueva (mas de las 12 del laboratorio)", f"{n} pruebas",
              "agregue una prueba en pruebas/test_api.py")
    flujo = BASE / ".github" / "workflows" / "api.yml"
    verificar(flujo.exists(), "Flujo de GitHub Actions en .github/workflows")
    anotar("manual", "Ejecucion en verde en la pestana Actions de GitHub: captura en el informe")
    servicio_activo(f"{AIRFLOW}/api/v2/monitor/health", "Airflow", "bash iniciar_parte.sh 3")
    af = Airflow("parte3_servicio")
    if verificar(af.token is not None, "Sesion en Airflow", si_falla="no se pudo iniciar sesion"):
        ejecuciones = [e for e in af.ejecuciones("liberacion_canary") if e["state"] == "success"]
        if verificar(bool(ejecuciones), "Ejecucion exitosa de liberacion_canary", f"{len(ejecuciones)}",
                     "ejecute el DAG con la API encendida y decida en Required Actions"):
            tareas = af.tareas("liberacion_canary", ejecuciones[0]["dag_run_id"])
            camino = "promover" if tareas.get("promover") == "success" else (
                "revertir" if tareas.get("revertir") == "success" else "sin decision")
            verificar(tareas.get("decision_negocio") == "success" or camino == "revertir",
                      "La ultima ejecucion termino con una decision", camino)
    campeon = version_por_alias("modelo_fuga", "champion")
    etiquetas = {t["key"]: t["value"] for t in (campeon or {}).get("tags", [])}
    verificar(bool(etiquetas.get("aprobado_por")), "El campeon final tiene la etiqueta aprobado_por",
              f"version {campeon['version']}: {etiquetas.get('aprobado_por')}" if campeon else "",
              "despues de la vuelta atras, ejecute el DAG otra vez y apruebe la version 3")
    anotar("manual", "Reversa ensayada por alias y por imagen, con sus tiempos: en el informe")


# ---------- parte 4 ----------

def actividad_4_1(_):
    titulo("Actividad 4.1 · Tablero del servicio y deriva")
    codigo, metricas = http(f"{API}/metrics")
    if verificar(codigo == 200 and "fuga_latencia_segundos" in metricas, "La API publica sus metricas en /metrics",
                 si_falla="inicie la API de parte4_monitoreo: uvicorn app.main:app --port 8000"):
        for escenario in ("normal", "competidor", "error_datos"):
            verificar(f'escenario="{escenario}"' in metricas, f"Trafico simulado del escenario {escenario}",
                      si_falla=f"python simulador/enviar_trafico.py --escenario {escenario}")
    codigo, r = http_json("http://localhost:9090/api/v1/targets")
    activos = [t for t in r.get("data", {}).get("activeTargets", []) if t.get("health") == "up"]
    verificar(bool(activos), "Prometheus recolecta la API (objetivo up)", f"{len(activos)} objetivos",
              "revise que Docker este encendido y la API responda en el puerto 8000")
    _, r = http_json("http://localhost:9090/api/v1/alerts")
    alertas = [a for a in r.get("data", {}).get("alerts", []) if a.get("labels", {}).get("alertname") == "OfertasFueraDeRango"]
    verificar(bool(alertas), "Alerta OfertasFueraDeRango activa (pending o firing)",
              ", ".join(f"{a.get('state')} {a.get('labels', {}).get('escenario', '')}" for a in alertas),
              "envie la semana error_datos y espere un minuto")
    codigo, r = http_json("http://localhost:3000/api/health")
    verificar(codigo == 200, "Grafana responde", r.get("version", ""))
    for escenario in ("normal", "competidor", "error_datos"):
        reporte = BASE / "parte4_monitoreo" / "reportes" / f"deriva_{escenario}.html"
        verificar(reporte.exists(), f"Reporte de Evidently del escenario {escenario}",
                  si_falla=f"python monitoreo/reporte_deriva.py --escenario {escenario}")
    anotar("manual", "Capturas del tablero y diagnostico de tres lineas: en el informe")
    anotar("manual", "Ampliacion: umbrales de alerta justificados: en el informe")


def actividad_4_2(_):
    titulo("Actividad 4.2 · Alertas, diagnostico, reentrenamiento y ficha")
    if not servicio_activo(f"{MLFLOW}/health", "MLflow", "bash iniciar_parte.sh 4"):
        return
    servicio_activo(f"{AIRFLOW}/api/v2/monitor/health", "Airflow", "bash iniciar_parte.sh 4")
    af = Airflow("parte4_monitoreo")
    if verificar(af.token is not None, "Sesion en Airflow", si_falla="no se pudo iniciar sesion"):
        ejecuciones = [e for e in af.ejecuciones("monitoreo_semanal") if e["state"] == "success"]
        por_escenario = {}
        for e in ejecuciones:
            por_escenario.setdefault((e.get("conf") or {}).get("escenario", "normal"), e)
        for escenario in ("normal", "error_datos", "competidor"):
            verificar(escenario in por_escenario, f"Ejecucion exitosa con el escenario {escenario}",
                      si_falla=f"ejecute monitoreo_semanal con escenario = {escenario}")
        if "error_datos" in por_escenario:
            t = af.tareas("monitoreo_semanal", por_escenario["error_datos"]["dag_run_id"])
            verificar(t.get("alerta_calidad") == "success" and t.get("reentrenar") != "success",
                      "Error de datos: alerta de calidad y sin reentrenar")
        if "competidor" in por_escenario:
            t = af.tareas("monitoreo_semanal", por_escenario["competidor"]["dag_run_id"])
            verificar(t.get("reentrenar") == "success" and t.get("evaluar_retador") == "success",
                      "Competidor: retador entrenado y evaluado en un periodo separado")
            decision = "liberar con canary" if t.get("preparar_canary") == "success" else (
                "conservar campeon" if t.get("conservar_campeon") == "success" else "")
            verificar(bool(decision), "Decision del negocio registrada", decision,
                      "responda la decision en Required Actions de Airflow")
    ficha = BASE / "parte4_monitoreo" / "reportes" / "ficha_modelo_fuga.md"
    verificar(ficha.exists(), "Ficha del modelo generada", str(ficha.relative_to(BASE)))
    campeon = version_por_alias("modelo_fuga", "champion")
    etiquetas = {t["key"]: t["value"] for t in (campeon or {}).get("tags", [])}
    verificar(bool(etiquetas.get("ultima_revision")), "La version campeona tiene la ultima revision en MLflow",
              etiquetas.get("ultima_revision", ""))
    anotar("manual", "Ampliacion: sensibilidad por segmento del campeon y del retador: en el informe")
    anotar("manual", "Ficha completa con propositos, limitaciones y responsable: en el informe")


ACTIVIDADES = {"1.1": actividad_1_1, "1.2": actividad_1_2, "2.1": actividad_2_1, "2.2": actividad_2_2,
               "3.1": actividad_3_1, "3.2": actividad_3_2, "4.1": actividad_4_1, "4.2": actividad_4_2}


def main():
    p = argparse.ArgumentParser(description="Comprueba los criterios de aceptacion de una actividad")
    p.add_argument("actividad", choices=list(ACTIVIDADES))
    p.add_argument("--participante", default=None,
                   help="identificador usado en MLflow y Airflow (por defecto, el de participante.txt)")
    a = p.parse_args()
    if a.participante is None:
        archivo = BASE / "participante.txt"
        a.participante = archivo.read_text().strip() if archivo.exists() else ""
        if not a.participante:
            raise SystemExit("Falta participante.txt: ejecute bash instalar.sh <su_usuario>")
    print(f"Trabajo final MLOps · participante {a.participante} · comprobacion del {time.strftime('%Y-%m-%d %H:%M')}")
    ACTIVIDADES[a.actividad](a)
    ok, x, manual = (resultados.count(e) for e in ("ok", "x", "manual"))
    print(f"\nResultado: {ok} de {ok + x} criterios automaticos cumplidos; {manual} se revisan en el informe.")
    sys.exit(0 if x == 0 else 1)


if __name__ == "__main__":
    main()
