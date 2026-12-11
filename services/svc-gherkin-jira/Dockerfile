FROM python:3.11-slim
WORKDIR /app
COPY svc-gherkin-jira/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
RUN pip install --no-cache-dir debugpy
COPY common ./common
COPY svc-gherkin-jira/worker.py .
CMD ["python", "-u", "worker.py"]