# syntax=docker/dockerfile:1.7
# Image du site éditorial RPC (landing.demo). Contexte de build = ./landing

FROM ghcr.io/astral-sh/uv:python3.13-trixie-slim@sha256:46bc0916a30aded96609f43290be9dd00e74ebc6e9a6cb70adc021205b17641a AS builder

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PROJECT_ENVIRONMENT=/app/.venv

WORKDIR /app

RUN --mount=type=cache,target=/root/.cache/uv \
    --mount=type=bind,source=uv.lock,target=uv.lock \
    --mount=type=bind,source=pyproject.toml,target=pyproject.toml \
    uv sync --locked --no-install-project --no-dev

COPY . /app

# collectstatic n'ouvre pas de connexion : valeurs factices, jamais utilisées à l'exécution
RUN SECRET_KEY=build DATABASE_URL=postgres://build@localhost/build SF_USE_WHITENOISE=true \
    /app/.venv/bin/python manage.py collectstatic --no-input

FROM python:3.13-slim-trixie@sha256:168d3a5d10f2152f8e8d77b6843ac82c22a846cfefeef7afdf9aa630404e82a7 AS runtime

# pip ne sert pas à l'exécution : retiré pour réduire la surface (et ses dépendances embarquées)
RUN apt-get update && apt-get upgrade -y \
    && rm -rf /var/lib/apt/lists/* \
    && apt-get clean \
    && pip uninstall -y pip

RUN addgroup --gid 1000 app \
  && adduser --uid 1000 --disabled-password --ingroup app app

WORKDIR /app
# Fichiers à root : l'utilisateur d'exécution ne peut pas modifier le code
COPY --from=builder /app /app

ENV PATH="/app/.venv/bin:$PATH" \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    SF_USE_WHITENOISE=true

USER app
EXPOSE 8000
# --no-control-socket : gunicorn >= 26 écrit sinon un socket dans le répertoire de travail (racine en lecture seule)
# --worker-tmp-dir : fichiers de battement des workers hors de la racine
ENTRYPOINT ["gunicorn", "config.wsgi:application", "--bind", "0.0.0.0:8000", "--workers", "2", "--access-logfile", "-", "--no-control-socket", "--worker-tmp-dir", "/tmp"]
