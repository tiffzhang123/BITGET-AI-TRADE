# syntax=docker/dockerfile:1
FROM python:3.12-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1
WORKDIR /app
COPY pyproject.toml ./
COPY src ./src
RUN --mount=type=secret,id=pip_ca,target=/run/secrets/pip_ca \
    if [ -f /run/secrets/pip_ca ]; then export PIP_CERT=/run/secrets/pip_ca; fi; \
    python -m pip install --no-cache-dir '.[dev,nautilus]' \
    && groupadd --gid 1000 trader \
    && useradd --uid 1000 --gid 1000 --create-home trader \
    && mkdir /app/data \
    && chown trader:trader /app/data
USER trader
EXPOSE 8000
ENTRYPOINT ["bitget-trade"]
CMD ["run", "--mode", "paper", "--symbols", "all", "--db", "/app/data/paper.db", "--host", "0.0.0.0", "--port", "8000"]
