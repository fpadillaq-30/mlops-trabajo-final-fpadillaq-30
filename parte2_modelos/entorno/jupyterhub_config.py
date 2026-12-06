# JupyterHub local del trabajo final: un solo participante, en su propio computador.
# Usuario: el identificador de participante.txt (por ejemplo jperez). Contrasena: mlops2026
import os
from pathlib import Path

BASE = Path(__file__).resolve().parents[1]          # carpeta mlops-sesion3
ESTADO = BASE / "entorno" / "estado"
(ESTADO / "usuarios").mkdir(parents=True, exist_ok=True)

c.JupyterHub.ip = "127.0.0.1"
c.JupyterHub.port = 8000
c.JupyterHub.db_url = f"sqlite:///{ESTADO / 'jupyterhub.sqlite'}"
c.JupyterHub.cookie_secret_file = str(ESTADO / "jupyterhub_cookie_secret")
c.ConfigurableHTTPProxy.pid_file = str(ESTADO / "jupyterhub-proxy.pid")
c.ConfigurableHTTPProxy.command = [str(BASE / "entorno" / "node_modules" / ".bin" / "configurable-http-proxy")]

# Autenticacion de prueba: solo el participante, con la contrasena comun.
# En un servidor real se usa PAM, OAuth (GitHub, Google, Entra ID) o LDAP.
c.JupyterHub.authenticator_class = "dummy"
c.DummyAuthenticator.password = "mlops2026"
_archivo = BASE.parent / "participante.txt"
if _archivo.exists() and _archivo.read_text().strip():
    c.Authenticator.allowed_users = {_archivo.read_text().strip()}
else:
    c.Authenticator.allow_all = True

# Cada usuario recibe su servidor de cuadernos, abierto en la carpeta del curso.
c.JupyterHub.spawner_class = "simple"
c.SimpleLocalProcessSpawner.home_dir_template = str(ESTADO / "usuarios" / "{username}")
c.Spawner.notebook_dir = str(BASE)
c.Spawner.default_url = "/lab"
c.Spawner.http_timeout = 90        # margen para computadores lentos
c.Spawner.start_timeout = 120
if os.geteuid() == 0:              # solo si se ejecuta como root (no recomendado)
    c.Spawner.args = ["--allow-root"]
c.Spawner.environment = {"MLFLOW_TRACKING_URI": "http://localhost:5000", "MLFLOW_DISABLE_AGENT_HINT": "1"}
