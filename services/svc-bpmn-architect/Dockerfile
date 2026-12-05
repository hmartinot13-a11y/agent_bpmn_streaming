FROM python:3.11-slim
WORKDIR /app
COPY svc-bpmn-architect/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
RUN pip install --no-cache-dir debugpy
COPY common ./common
COPY svc-bpmn-architect/worker.py .
CMD ["python", "-u", "worker.py"]