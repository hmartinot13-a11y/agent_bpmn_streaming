# Dockeriser le projet version lourde sans le front end
## docker compose up -d --build

# Dockeriser le projet avec les plus petites images, inclus le frontend 
docker compose -f docker-compose-light.yml up -d --build

#### docker compose -f docker-compose.yml -f docker-compose.streaming.yml up -d --build

# tester le pipeline
curl -X POST http://localhost:8000/api/v2/processes \
  -H "Content-Type: application/json" \
  -d '{"prompt": "Processus de validation de crédit immobilier"}'

# create virtual env to install lib
python -m venv .venv
# to activate .venv
source .venv/Scripts/activate
# install lib
python.exe -m pip install --upgrade pip
python -m pip install pymongo
python -m pip show pymongo
# to disable .venv
deactivate
docker compose -f docker-compose-light.yml -f docker-compose-debug.yml up -d --build
docker compose -f docker-compose-light.yml build --no-cache svc-bpmn-architect

# MongoDB
https://cloud.mongodb.com/v2/6b12f78bd6375226762cd566#/explorer/6b13174e4229d140c6132c5d/agent_bpmn_streaming/processes/find
# Apache
http://localhost:8082/#/job/running
# Kafka topics - Redpanda streaming
http://localhost:8085/overview
# front-end
localhost:3000




    import debugpy
    debugpy.breakpoint()

    __init__.py
  docker exec -it agent_bpmn_streaming/agent-api_gateway bash
  find /app -type d
 
 dockerfile (ORIGINAL)
 COPY common ./common

docker ps
docker stop agent-frontend-web      
docker build -t agent-frontend-web .


SYSTEM_PROMPT = """Tu es un expert en modélisation BPMN 2.0.
À partir du besoin métier fourni, génère UNIQUEMENT un document XML BPMN 2.0 valide et complet.
Contraintes strictes :
- Retourne uniquement du XML pur (pas de balises ```xml, pas de texte avant ou après).
- Inclus un élément racine <bpmn:definitions> (avec namespaces bpmn, bpmndi, dc, di), un <bpmn:process> avec startEvent, tâches/passerelles/sequenceFlow cohérents, et un <bpmndi:BPMNDiagram> avec <bpmndi:BPMNPlane>, <bpmndi:BPMNShape> et <bpmndi:BPMNEdge> pour que le diagramme soit visible dans bpmn-js.
- Vérifie que tous les identifiants (id, sourceRef, targetRef, bpmnElement) sont uniques et cohérents."""




# Create the Mango DB
export MONGO_DB=agent_bpmn_streaming
python init_mongo_db.py

# Si vous lancez 
python -m compile
all backend-api, pytest, uvicorn ou tout autre script Python en dehors des conteneurs Docker, vous devez activer .venv au préalable afin d'utiliser les bibliothèques installées dans votre projet (fastapi, mcp, openai, etc.) plutôt que le Python global de Windows.
# Pour compiler les containers dockers
## Pour compiler TOUS les conteneurs dans docker
docker compose up -d --build
## Pour compiler UNIQUEMENT le font-end
docker compose up -d --build frontend
## Pour compiler UNIQUEMENT le back-end
docker compose up -d --build backend
## Pour compiler UNIQUEMENT le mcp-bpmn
docker compose up -d --build mcp-bpmn
## Pour compiler UNIQUEMENT le gestionnaire de work-flow
docker compose up -d --build n8n
## Autre solution non recommandé pour compiler le frontend séparément dans docker
cd frontend-web | npm install | npm run build



# Observer le temps réel :

## Kafka UI (http://localhost:8085) : Visualise les topics bpmn.prompts.requested, bpmn.diagrams.generated et gherkin.stories.synced se créer et se remplir.

## MongoDB Atlas : Observe le document passer de PROMPT_RECEIVED à BPMN_GENERATED puis COMPLETED.

## Flink Web UI (http://localhost:8082) : Vérifie que le JobManager et le TaskManager sont actifs, prêts à recevoir un job PyFlink de corrélation entre gherkin.stories.synced et un topic jira.webhooks.events.



docker logs agent-mcp-bpmn

docker exec agent-svc-bpmn-architect curl -I http://mcp-bpmn:8001/sse


git config user.name "hmartinot13-a11y"
git config user.email "h.martinot13@gmail.com"

git init -b main
git status
git add .
git commit -m "Initial commit: agent_bpmn_streaming"

git remote add origin https://github.com/hmartinot13-a11y/agent_bpmn_streaming.git
git pull origin main --allow-unrelated-histories
git push -u origin main


# Pour faire fonctionner le projet (étapes à respecter)
Se connecter sur mangoDB avec mon compte h.martinot13@gmail.com
optenir une IP
stopper tous les containers dockers
recompiler le projet de 0
executer en mode debug. 
Optenir un diagramme bpmn -> generation de stories automatique sur base du bpmn
Lancer l'envoie des stories vers JIRA en utilisant le n8n

