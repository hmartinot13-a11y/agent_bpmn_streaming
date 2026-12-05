import os
from datetime import datetime, timezone
from pymongo import ASCENDING, DESCENDING, MongoClient
from pymongo.errors import OperationFailure, PyMongoError


def get_env(name: str, default: str | None = None) -> str:
    value = os.getenv(name, default)
    if not value:
        raise ValueError(f"Missing required environment variable: {name}")
    return value


def init_database() -> None:
    mongo_uri = get_env("MONGO_URI", "mongodb://localhost:27017")
    db_name = get_env("MONGO_DB", "agent_bpmn_streaming")

    client = MongoClient(mongo_uri, serverSelectionTimeoutMS=5000)

    try:
        # Verify connection before creating collections/indexes
        client.admin.command("ping")
        db = client[db_name]

        existing_collections = set(db.list_collection_names())

        # Define target collections for streaming events, workflow state, and generated stories
        collections_to_create = [
            "bpmn_events",
            "workflow_states",
            "gherkin_stories",
        ]

        for col_name in collections_to_create:
            if col_name not in existing_collections:
                db.create_collection(col_name)
                print(f"[OK] Created collection: {col_name}")
            else:
                print(f"[SKIP] Collection already exists: {col_name}")

        # 1. Raw / ingested stream events (with optional 30-day TTL cleanup)
        db["bpmn_events"].create_index(
            [("event_id", ASCENDING)],
            unique=True,
            name="idx_bpmn_events_event_id_unique",
        )
        db["bpmn_events"].create_index(
            [("process_instance_id", ASCENDING), ("timestamp", DESCENDING)],
            name="idx_bpmn_events_instance_ts",
        )
        db["bpmn_events"].create_index(
            [("created_at", ASCENDING)],
            expireAfterSeconds=60 * 60 * 24 * 30,
            name="idx_bpmn_events_ttl_30d",
        )

        # 2. Stateful / aggregated workflow projections (e.g., from Flink)
        db["workflow_states"].create_index(
            [("process_instance_id", ASCENDING)],
            unique=True,
            name="idx_workflow_states_instance_unique",
        )
        db["workflow_states"].create_index(
            [("updated_at", DESCENDING)],
            name="idx_workflow_states_updated_at",
        )

        # 3. Generated Gherkin / Jira sync records
        db["gherkin_stories"].create_index(
            [("process_id", ASCENDING), ("element_id", ASCENDING)],
            unique=True,
            name="idx_gherkin_stories_process_element_unique",
        )
        db["gherkin_stories"].create_index(
            [("jira_issue_key", ASCENDING)],
            sparse=True,
            name="idx_gherkin_stories_jira_key",
        )

        # Optional: write a metadata marker so the database is immediately visible
        db["_meta"].update_one(
            {"_id": "init_info"},
            {
                "$set": {
                    "project": "agent_bpmn_streaming",
                    "initialized_at": datetime.now(timezone.utc),
                    "schema_version": 1,
                }
            },
            upsert=True,
        )

        print(f"[DONE] Database '{db_name}' is ready.")
    except OperationFailure as exc:
        print(f"[ERROR] MongoDB authentication or permission failure: {exc}")
        raise
    except PyMongoError as exc:
        print(f"[ERROR] MongoDB connection or command failure: {exc}")
        raise
    finally:
        client.close()


if __name__ == "__main__":
    init_database()