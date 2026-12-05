import debugpy; debugpy.breakpoint()
import asyncio
import json
import os
from datetime import datetime, timezone
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from common.db import processes_col

KAFKA_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")


async def generate_bpmn_from_llm(prompt: str) -> str:
    """
    REMPLACE CETTE FONCTION PAR TON APPEL LLM / OLLAMA + VALIDATION XML EXISTANT.
    """
    await asyncio.sleep(2)  # Simulation du temps d'inférence LLM
    return f"""<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" id="Defs_1">
  <bpmn:process id="Process_1" isExecutable="true">
    <bpmn:startEvent id="Start_1" name="Début: {prompt[:25]}" />
    <bpmn:task id="Task_1" name="Vérification Conformité" />
    <bpmn:endEvent id="End_1" name="Fin" />
    <bpmn:sequenceFlow id="Flow_1" sourceRef="Start_1" targetRef="Task_1" />
    <bpmn:sequenceFlow id="Flow_2" sourceRef="Task_1" targetRef="End_1" />
  </bpmn:process>
</bpmn:definitions>"""


async def consume():
    consumer = AIOKafkaConsumer(
        "bpmn.prompts.requested",
        bootstrap_servers=KAFKA_SERVERS,
        group_id="group-bpmn-architect",
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    )
    producer = AIOKafkaProducer(
        bootstrap_servers=KAFKA_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    await consumer.start()
    await producer.start()
    print("[svc-bpmn-architect] En écoute sur bpmn.prompts.requested...")

    try:
        async for msg in consumer:
            payload = msg.value
            process_id = payload["process_id"]
            prompt = payload["prompt"]

            bpmn_xml = await generate_bpmn_from_llm(prompt)
            now = datetime.now(timezone.utc).isoformat()

            # Mise à jour Atlas -> déclenche automatiquement le stream SSE vers React
            await processes_col.update_one(
                {"_id": process_id},
                {
                    "$set": {"bpmn_xml": bpmn_xml, "status": "BPMN_GENERATED"},
                    "$push": {"events": {"step": "BPMN_GENERATED", "ts": now}},
                },
            )

            # Passage de relais au microservice suivant via Kafka
            await producer.send_and_wait(
                "bpmn.diagrams.generated",
                {
                    "process_id": process_id,
                    "project_key": payload["project_key"],
                    "bpmn_xml": bpmn_xml,
                },
            )
            print(f"[svc-bpmn-architect] BPMN généré pour {process_id}")
    finally:
        await consumer.stop()
        await producer.stop()


if __name__ == "__main__":
    # import debugpy; 
    # debugpy.breakpoint()
    asyncio.run(consume())