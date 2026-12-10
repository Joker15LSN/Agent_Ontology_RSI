import os

import psycopg
from fastapi import FastAPI, HTTPException

from .contracts import Trajectory
from .online import generate_demo_trace

app = FastAPI(title="Agent Ontology RSI Demo")


@app.get("/api/health")
def health() -> dict[str, str]:
    database_url = os.environ.get("DATABASE_URL")
    if not database_url:
        raise HTTPException(status_code=503, detail="Database is not configured")

    try:
        with psycopg.connect(database_url, connect_timeout=2) as connection:
            connection.execute("SELECT 1")
    except psycopg.Error as error:
        raise HTTPException(status_code=503, detail="Database unavailable") from error

    return {"status": "ready"}


@app.get("/api/demo/trace", response_model=Trajectory)
def demo_trace() -> Trajectory:
    return generate_demo_trace()
