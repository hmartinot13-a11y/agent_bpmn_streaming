FROM python:3.11-slim
WORKDIR /app
COPY api-gateway/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
RUN pip install httpx
RUN pip install --no-cache-dir debugpy
COPY common/db.py .
COPY api-gateway/main.py .
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]