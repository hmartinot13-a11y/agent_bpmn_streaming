# Dockeriser le projet version lourde sans le front end
## docker compose up -d --build

# Dockeriser le projet avec les plus petites images, inclus le frontend 
docker compose -f docker-compose-light.yml up -d --build

#### docker compose -f docker-compose.yml -f docker-compose.streaming.yml up -d --build

# tester le pipeline
curl -X POST http://localhost:8000/api/v2/processes \
  -H "Content-Type: application/json" \
  -d '{"prompt": "Processus de validation de crédit immobilier"}'


# Observer le temps réel :

## Kafka UI (http://localhost:8085) : Visualise les topics bpmn.prompts.requested, bpmn.diagrams.generated et gherkin.stories.synced se créer et se remplir.

## MongoDB Atlas : Observe le document passer de PROMPT_RECEIVED à BPMN_GENERATED puis COMPLETED.

## Flink Web UI (http://localhost:8082) : Vérifie que le JobManager et le TaskManager sont actifs, prêts à recevoir un job PyFlink de corrélation entre gherkin.stories.synced et un topic jira.webhooks.events.



docker logs agent-mcp-bpmn

