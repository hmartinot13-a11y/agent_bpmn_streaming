import debugpy; debugpy.breakpoint()
import json
import os
import uuid
from datetime import datetime, timezone
from contextlib import asynccontextmanager
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
from pydantic import BaseModel
from aiokafka import AIOKafkaProducer
import logging
import httpx
#from httpx import AsyncClient

from db import processes_col, gherkin_stories_col
# from common.db import processes_col

KAFKA_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
N8N_WEBHOOK = os.getenv("N8N_JIRA_WEBHOOK_URL", "http://host.docker.internal:5678/webhook/bpmn-to-jira")
N8N_WEBHOOK_SECRET = os.getenv("N8N_WEBHOOK_SECRET", "bpmn_jira_sync_9f8a7d6c5e4b3a2f1e0d9c8b7a6f5e4d")
producer: AIOKafkaProducer | None = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global producer
    producer = AIOKafkaProducer(
        bootstrap_servers=KAFKA_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    await producer.start()
    yield
    await producer.stop()


app = FastAPI(title="BPMN Agent Event Gateway", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

class ProcessRequest(BaseModel):
    prompt: str
    current_xml: str | None = None
    project_key: str = "BPMN"


@app.post("/api/v2/processes", status_code=202)
async def create_process(req: ProcessRequest):
    process_id = f"proc_{uuid.uuid4().hex[:10]}"
    now = datetime.now(timezone.utc).isoformat()

    doc = {
        "_id": process_id,
        "prompt": req.prompt,
        "project_key": req.project_key,
        "status": "PROMPT_RECEIVED",
        "bpmn_xml": None,
        "user_stories": [],
        "events": [{"step": "PROMPT_RECEIVED", "ts": now}],
    }
    await processes_col.insert_one(doc)

    # Publication asynchrone vers Kafka
    await producer.send_and_wait(
        "bpmn.prompts.requested",
        {"process_id": process_id, "prompt": req.prompt, "project_key": req.project_key},
    )
    return {"process_id": process_id, "status": "PROMPT_RECEIVED"}

@app.get("/api/v2/processes/{process_id}/stories")
async def get_process_stories(process_id: str):
    """Récupère les user stories générées pour un process donné."""
    process = await gherkin_stories_col.find_one({"_id": process_id})
    if not process:
        return {"error": "Process not found"}, 404
    stories = process.get("user_stories", [])
    # Exemple d'appel optionnel à ton webhook n8n existant :
    logger = logging.getLogger(__name__)
    if N8N_WEBHOOK:
        try:
            async with httpx.AsyncClient(timeout=30.0) as client:
                resp = await client.post(
                    N8N_WEBHOOK,
                    json={"stories": stories},
                    headers={"X-Webhook-Secret": N8N_WEBHOOK_SECRET},
                )
                #response_data.n8n_dispatched = resp.is_success
                #resp = await client.post(N8N_WEBHOOK, json={"stories": stories})
                resp.raise_for_status()
        except httpx.HTTPError as exc:
            logger.warning("Failed to notify n8n webhook %s: %s", N8N_WEBHOOK, exc)
        return {"stories": stories}, 200   

@app.get("/api/v2/processes/{process_id}/stream")
async def stream_process_updates(process_id: str):
    """Pousse en temps réel vers React chaque évolution du document MongoDB Atlas."""
    async def event_generator():
        # 1. Envoyer l'état initial
        current = await processes_col.find_one({"_id": process_id})
        #StoriesToJira = await gherkin_stories_col.find_one({"_id": process_id})
        if current:
            yield f"data: {json.dumps(current, default=str)}\n\n"
            if current.get("status") == "COMPLETED":
                return

        # 2. Écouter les Change Streams MongoDB Atlas sur ce document précis
        pipeline = [{"$match": {"documentKey._id": process_id}}]
        async with processes_col.watch(pipeline, full_document="updateLookup") as stream:
            async for change in stream:
                updated_doc = change.get("fullDocument")
                if updated_doc:
                    yield f"data: {json.dumps(updated_doc, default=str)}\n\n"
                    if updated_doc.get("status") in ("COMPLETED", "FAILED"):
                        break

    return StreamingResponse(event_generator(), media_type="text/event-stream")