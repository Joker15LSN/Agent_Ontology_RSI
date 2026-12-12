FROM python:3.12-slim-bookworm AS runtime

WORKDIR /app
RUN pip install --no-cache-dir uv==0.11.7
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-dev --extra server --extra governance --no-install-project --no-managed-python
COPY README.md ./
COPY src ./src
COPY docker ./docker
RUN uv sync --locked --no-dev --extra server --extra governance --no-editable --no-managed-python
COPY tests ./tests
ENV MIGRATION_DIR=/app/docker/migrations \
    SEED_FILE=/app/docker/seed/demo-v1.json \
    ONTOLOGY_SEED_FILE=/app/docker/seed/ontology-v1.json \
    GOVERNANCE_SEED_FILE=/app/docker/seed/governance-v1.json \
    HARNESS_ASSET_DIR=/app/docker/harness/v1 \
    HARNESS_SEED_FILE=/app/docker/seed/harness-v1.json \
    EXPERIENCE_SEED_FILE=/app/docker/seed/experience-v1.json \
    EVOLUTION_SEED_FILE=/app/docker/seed/evolution-v1.json \
    COUNTERFACTUAL_SEED_FILE=/app/docker/seed/counterfactual-v1.json \
    SCHEDULER_SEED_FILE=/app/docker/seed/scheduler-v1.json \
    HARNESS_ASSET_V2_DIR=/app/docker/harness/v2 \
    ONTOLOGY_WORKSPACE_DIR=/app/data/workspace \
    EXPERIENCE_DIR=/app/data/experience

EXPOSE 8000
CMD [".venv/bin/uvicorn", "agent_ontology_rsi.api:app", "--host", "0.0.0.0", "--port", "8000"]

FROM runtime AS scheduler-worker
RUN --mount=type=cache,target=/root/.cache/uv UV_LINK_MODE=copy uv sync --locked --no-dev --extra server --extra governance --extra scheduler --no-editable --no-managed-python

FROM runtime AS api
