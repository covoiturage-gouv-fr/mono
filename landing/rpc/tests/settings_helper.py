import json
import subprocess
import sys

from django.conf import settings

BASE_ENV = {"SECRET_KEY": "test", "DATABASE_URL": "postgres://u@localhost/db"}
# Le .env local ne doit pas fausser les valeurs par défaut testées.
CODE = """
import dotenv, json, sys
dotenv.load_dotenv = lambda *a, **k: None
import config.settings as s
print(json.dumps({n: getattr(s, n, None) for n in sys.argv[1:]}, default=str))
"""


def run(args, env):
    return subprocess.run(
        [sys.executable, *args],
        cwd=settings.BASE_DIR,
        env={"PATH": "/usr/bin:/bin", **BASE_ENV, **env},
        capture_output=True,
        text=True,
    )


def run_settings(names, **env):
    """Charge config.settings dans un processus propre ; renvoie (valeurs ou None, stderr)."""
    result = run(["-c", CODE, *names], env)
    return (json.loads(result.stdout) if result.returncode == 0 else None), result.stderr


def run_manage(*args, **env):
    return run(["manage.py", *args], env)
