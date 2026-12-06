# MLOps · Trabajo final · Sesiones 2 a 5

Repositorio inicial del trabajo final individual: el caso de fuga de clientes desde los datos hasta el monitoreo.

| Carpeta | Parte | Herramientas |
| --- | --- | --- |
| `parte1_datos/` | 1 · Datos (sesión 2) | Git, DVC, Jupytext, Feast |
| `parte2_modelos/` | 2 · Modelos (sesión 3) | JupyterHub, MLflow, Optuna, Airflow |
| `parte3_servicio/` | 3 · Servicio (sesión 4) | FastAPI, Docker, pytest, GitHub Actions, Airflow |
| `parte4_monitoreo/` | 4 · Monitoreo (sesión 5) | Prometheus, Grafana, Evidently, Airflow, MLflow |
| `probar/` | Todas | Comprobación de los criterios de aceptación |

## 1. Instalar las herramientas

Opción A, **GitHub Codespaces**: en GitHub, **Code → Codespaces → Create codespace**. El codespace ejecuta
`bash instalar.sh` solo (10 a 15 minutos la primera vez), con su usuario de GitHub como identificador.
Se recomienda una máquina de 4 núcleos.

Opción B, **Ubuntu en WSL o Linux**: se necesitan Python 3.12, git, curl y Docker.

```bash
sudo apt update && sudo apt install -y python3.12 python3.12-venv git curl
bash instalar.sh jperez        # su identificador personal
```

`instalar.sh` guarda su identificador en `participante.txt` (da nombre a sus experimentos y a su
modelo: `lab1_jperez`, `modelo_fuga_jperez`), crea dos entornos de Python (`.venv-datos` para la parte 1 y `.venv-ciclo` para las partes
2 a 4, porque Feast no es compatible con las versiones del resto), instala el proxy de JupyterHub,
descarga las imágenes de Docker y termina con `verificar_herramientas.py`. Si todo está bien, la última
línea dice `HERRAMIENTAS LISTAS`.

## 2. Trabajar una parte a la vez

Las partes 2, 3 y 4 usan los mismos puertos. `iniciar_parte.sh` apaga lo que esté encendido y enciende
lo de la parte elegida; lo registrado en cada parte se conserva.

```bash
bash iniciar_parte.sh 2        # 1, 2, 3, 4 o detener
```

| Servicio | Puerto | Parte |
| --- | --- | --- |
| JupyterHub (usuario: su identificador, contraseña `mlops2026`) | 8000 | 2 |
| API de fuga | 8000 | 3 y 4 |
| MLflow | 5000 | 2, 3 y 4 |
| Airflow (usuario y contraseña: los muestra `iniciar_parte.sh`) | 8080 | 2, 3 y 4 |
| Prometheus | 9090 | 4 |
| Grafana (usuario `admin`, contraseña `mlops-sesion5`) | 3000 | 4 |
| Reportes de Evidently | 8090 | 4 |

Cada parte empieza desde el estado de referencia de la sesión anterior (por ejemplo, la parte 3
registra el campeón aprobado en la sesión 3). Así puede avanzar aunque una parte anterior
haya quedado incompleta.

## 3. Comprobar cada actividad

```bash
bash probar.sh 1.1
bash probar.sh 2.1
```

Actividades: `1.1`, `1.2`, `2.1`, `2.2`, `3.1`, `3.2`, `4.1`, `4.2`. Cada criterio aparece como `[OK]`,
`[X ]` (con la indicación de qué falta) o `[..]` (se revisa en el informe). La salida se pega en el
informe como evidencia.

## Reglas del repositorio

- Los datos van al remoto de DVC, no a GitHub.
- Nunca se suben contraseñas, claves ni archivos `.env`.
- El flujo `.github/workflows/api.yml` prueba y construye la API en cada cambio de `parte3_servicio/`.
