import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from functools import lru_cache
from typing import Annotated

from fastapi import Depends, FastAPI, HTTPException
from pydantic import BaseModel

from task_runner.database import DB_PATH, initialize_database
from task_runner.handler import REGISTRY
from task_runner.storage import JobStore, make_store


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    initialize_database(DB_PATH)
    yield
    
app = FastAPI(title="Task Runner",lifespan=lifespan)

BACKEND = os.environ.get("TASKRUNNER_BACKEND", "sqlite")

@lru_cache
def get_store() -> JobStore:
    return make_store(BACKEND, DB_PATH)


class JobRequest(BaseModel):
    type: str
    payload: dict
    idempotency_key: str | None = None


@app.post("/jobs",status_code=201)
def create_job(request: JobRequest,store: Annotated[JobStore,Depends(get_store)])->dict:
    if request.type not in REGISTRY:
        raise HTTPException(status_code=422,detail="unknown job type") 
    try:
        job_id = store.submit_job(request.type,request.payload,idempotency_key=request.idempotency_key)
    except ValueError as exc:
        raise  HTTPException(status_code=409,detail="a job with similar key already exists") from exc
    
    return {"id":job_id}

@app.get("/jobs/{job_id}",status_code=200)
def retrieve_job(job_id: int , store: Annotated[JobStore,Depends(get_store)])->dict:
    job = store.get_job(job_id)
    
    if job is None:
        raise HTTPException(status_code=404,detail="no job with matching id")
    
    return job