# import debugpy; debugpy.breakpoint()
import asyncio
import json
import os
from datetime import datetime, timezone
import httpx
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from common.db import processes_col

KAFKA_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
N8N_WEBHOOK = os.getenv("N8N_JIRA_WEBHOOK_URL")


async def extract_gherkin_and_sync_jira(bpmn_xml: str, project_key: str) -> list[dict]:
    """
    REMPLACE PAR TON EXTRACTION GHERKIN + APPEL WEBHOOK N8N / API JIRA EXISTANT.
    """
    await asyncio.sleep(2)
    stories = [
        {
            "story_id": "US-01",
            "jira_key": f"{project_key}-101",
            "jira_status": "To Do",
            "gherkin": "Feature: Vérification Conformité\n  Scenario: Dossier valide\n    Given un dossier soumis\n    When la vérification s'exécute\n    Then le statut passe à Validé",
        }
    ]
    # Exemple d'appel optionnel à ton webhook n8n existant :
    # if N8N_WEBHOOK:
    #     async with httpx.AsyncClient() as client:
    #         await client.post(N8N_WEBHOOK, json={"stories": stories})
    return stories


async def consume():
    consumer = AIOKafkaConsumer(
        "bpmn.diagrams.generated",
        bootstrap_servers=KAFKA_SERVERS,
        group_id="group-gherkin-jira",
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    )
    producer = AIOKafkaProducer(
        bootstrap_servers=KAFKA_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    await consumer.start()
    await producer.start()
    print("[svc-gherkin-jira] En écoute sur bpmn.diagrams.generated...")

    try:
        async for msg in consumer:
            payload = msg.value
            process_id = payload["process_id"]

            stories = await extract_gherkin_and_sync_jira(
                payload["bpmn_xml"], payload["project_key"]
            )
            now = datetime.now(timezone.utc).isoformat()

            await processes_col.update_one(
                {"_id": process_id},
                {
                    "$set": {"user_stories": stories, "status": "COMPLETED"},
                    "$push": {"events": {"step": "COMPLETED", "ts": now}},
                },
            )

            # Événement publié pour Apache Flink (suivi/corrélation temps réel)
            await producer.send_and_wait(
                "gherkin.stories.synced",
                {"process_id": process_id, "stories": stories, "ts": now},
            )
            print(f"[svc-gherkin-jira] Stories synchronisées pour {process_id}")
    finally:
        await consumer.stop()
        await producer.stop()


if __name__ == "__main__":
    # import debugpy
    # debugpy.breakpoint()
    asyncio.run(consume())