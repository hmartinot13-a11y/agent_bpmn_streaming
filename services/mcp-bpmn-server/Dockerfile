FROM python:3.12-slim

# Installation de Node.js (pour bpmn-auto-layout) et curl (pour récupérer les XSD OMG)
RUN apt-get update && apt-get install -y --no-install-recommends \
    curl \
    nodejs \
    npm \
    libxml2-dev \
    libxslt-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Téléchargement des schémas XSD officiels OMG BPMN 2.0
RUN mkdir -p /app/schemas && \
    BASE_URL="https://www.omg.org/spec/BPMN/20100501" && \
    curl -sSL "$BASE_URL/BPMN20.xsd" -o /app/schemas/BPMN20.xsd && \
    curl -sSL "$BASE_URL/BPMNDI.xsd" -o /app/schemas/BPMNDI.xsd && \
    curl -sSL "$BASE_URL/DC.xsd" -o /app/schemas/DC.xsd && \
    curl -sSL "$BASE_URL/DI.xsd" -o /app/schemas/DI.xsd && \
    curl -sSL "$BASE_URL/Semantic.xsd" -o /app/schemas/Semantic.xsd

# Installation des dépendances Node.js
COPY package.json .
RUN npm install --omit=dev

# Installation des dépendances Python
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copie du code applicatif
COPY layout.js .
COPY server.py .

EXPOSE 8001

# Démarrage en mode HTTP/SSE par défaut (modifiable via variable d'environnement)
ENV MCP_TRANSPORT=sse
CMD ["python", "server.py"]