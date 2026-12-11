#import debugpy; debugpy.breakpoint()
import asyncio
import json
import os
from datetime import datetime, timezone
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
#from common.db import processes_col
from db import processes_col, gherkin_stories_col
from typing import Any
import hashlib
import xml.etree.ElementTree as ET
from pymongo import UpdateOne

KAFKA_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")

# Mémoire en cours de process : clé = diagram_id / process_id -> dernier hash XML traité
_last_seen_xml_hash: dict[str, str] = {}


def _xml_hash(xml_content: str) -> str:
    return hashlib.sha256(xml_content.strip().encode("utf-8")).hexdigest()


def _extract_bpmn_tasks(xml_content: str) -> list[dict[str, str]]:
    """Extrait les tâches/activités principales d'un XML BPMN 2.0 pour construire des stories."""
    if not xml_content or not xml_content.strip():
        return []

    root = ET.fromstring(xml_content)
    task_tags = {"task", "userTask", "serviceTask", "scriptTask", "businessRuleTask"}
    tasks: list[dict[str, str]] = []

    for elem in root.iter():
        local_name = elem.tag.split("}")[-1]
        if local_name in task_tags:
            task_id = elem.attrib.get("id", "")
            task_name = (elem.attrib.get("name") or task_id or "Tâche sans nom").strip()
            tasks.append({
                "id": task_id,
                "name": task_name,
                "type": local_name,
            })

    return tasks


def detect_drift(
    diagram_id: str,
    bpmn_xml: str,
    previous_hash: str | None,
) -> tuple[bool, str, str]:
    """
    Détermine s'il y a une dérive / nouveauté à traiter lors de l'affichage.
    Retourne (has_drift, reason, current_hash).
    """
    current_hash = _xml_hash(bpmn_xml)
    if not previous_hash:
        return True, "FIRST_DISPLAY", current_hash
    if previous_hash != current_hash:
        return True, "XML_CHANGED_SINCE_LAST_DISPLAY", current_hash
    return False, "UNCHANGED_XML", current_hash

def build_user_stories(
    diagram_id: str,
    bpmn_xml: str,
    reason: str,
) -> list[dict[str, Any]]:
    """Construit les user stories à envoyer vers les topics dédiés pour jira_sync."""
    tasks = _extract_bpmn_tasks(bpmn_xml)
    now_iso = datetime.now(timezone.utc).isoformat()
    stories: list[dict[str, Any]] = []

    if not tasks:
        stories.append({
            "story_id": f"{diagram_id}-MAIN",
            "diagram_id": diagram_id,
            "drift_reason": reason,
            "title": f"Implémenter le processus BPMN {diagram_id}",
            "gherkin": (
                f"Feature: Processus {diagram_id}\n"
                f"  Scenario: Exécution nominale du diagramme affiché\n"
                f"    Given le diagramme BPMN {diagram_id} est validé et affiché\n"
                f"    When le processus démarre\n"
                f"    Then les étapes métier attendues sont exécutées\n"
            ),
            "created_at": now_iso,
        })
        return stories

    for idx, task in enumerate(tasks, start=1):
        gherkin = (
            f"Feature: {task['name']}\n"
            f"  Scenario: Exécution de l'étape {task['name']} ({task['id']})\n"
            f"    Given le diagramme BPMN {diagram_id} est affiché\n"
            f"    When l'étape '{task['name']}' est déclenchée\n"
            f"    Then le comportement attendu ({task['type']}) est réalisé\n"
        )
        stories.append({
            "story_id": f"{diagram_id}-US-{idx:02d}",
            "diagram_id": diagram_id,
            "bpmn_element_id": task["id"],
            "bpmn_element_type": task["type"],
            "drift_reason": reason,
            "title": f"[{diagram_id}] {task['name']}",
            "gherkin": gherkin,
            "created_at": now_iso,
        })

    return stories

async def extract_gherkin(bpmn_xml: str, project_key: str) -> list[dict]:
    """
    EXTRACTION GHERKIN + APPEL WEBHOOK N8N / API JIRA EXISTANT.
    """
    if not bpmn_xml.strip():
        print(f"[drift_detector] Événement ignoré pour {project_key} : XML vide.")
        return

    prev_hash = _last_seen_xml_hash.get(project_key)
    has_drift, reason, current_hash = detect_drift(project_key, bpmn_xml, prev_hash)
    _last_seen_xml_hash[project_key] = current_hash

    if not has_drift:
        print(f"[drift_detector] Aucune dérive pour {project_key} ({reason}).")
        return

    stories = build_user_stories(project_key, bpmn_xml, reason)
    print(
        f"[drift_detector] {len(stories)} user story/stories publiée(s) pour "
    )
    return stories


def upsert_user_stories(collection, process_id: str, stories: list[dict]) -> None:
    if not stories:
        return

    now_iso = datetime.now(timezone.utc).isoformat()
    operations = []

    for story in stories:
        story_id = story["story_id"]
        story_doc = {
            **story,
            "updated_at": now_iso,
        }
        story_doc.setdefault("created_at", now_iso)

        # 1. If story_id already exists in user_stories, update the matching element
        operations.append(
            UpdateOne(
                {"_id": process_id, "user_stories.story_id": story_id},
                {
                    "$set": {
                        "Date": now_iso,
                        "user_stories.$": story_doc,
                    }
                },
                upsert=False,
            )
        )

        # 2. If story_id does not exist yet, append it (and ensure the parent doc exists)
        operations.append(
            UpdateOne(
                {"_id": process_id, "user_stories.story_id": {"$ne": story_id}},
                {
                    "$set": {"Date": now_iso},
                    "$push": {"user_stories": story_doc},
                },
                upsert=True,
            )
        )

    collection.bulk_write(operations, ordered=True)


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

            stories = await extract_gherkin(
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
            if stories:
                # Create stories in DB for sending to Jira
                upsert_user_stories(gherkin_stories_col, process_id, stories)

            # Événement publié pour Apache Flink (suivi/corrélation temps réel)
            await producer.send_and_wait(
                "gherkin.stories.created",
                {"process_id": process_id, "stories": stories, "ts": now},
            )
            print(f"[svc-gherkin-jira] Stories created pour {process_id}")
    finally:
        await consumer.stop()
        await producer.stop()


if __name__ == "__main__":
    import debugpy
    debugpy.breakpoint()
    asyncio.run(consume())