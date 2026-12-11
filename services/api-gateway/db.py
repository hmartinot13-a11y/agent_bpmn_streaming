import os
from motor.motor_asyncio import AsyncIOMotorClient

MONGO_URI = os.getenv("MONGO_URI")
# MONGO_DB = os.getenv("MONGO_DB", "agent_bpmn_rt")
MONGO_DB = os.getenv("MONGO_DB", "agent_bpmn_streaming")

client = AsyncIOMotorClient(MONGO_URI)
db = client[MONGO_DB]
processes_col = db["processes"]
gherkin_stories_col = db["gherkin_stories"]