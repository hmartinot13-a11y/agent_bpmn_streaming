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

from db import processes_col
# from common.db import processes_col
# from common.db import processes_col


KAFKA_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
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


@app.get("/api/v2/processes/{process_id}/stream")
async def stream_process_updates(process_id: str):
    """Pousse en temps réel vers React chaque évolution du document MongoDB Atlas."""
    async def event_generator():
        # 1. Envoyer l'état initial
        current = await processes_col.find_one({"_id": process_id})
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