FROM python:3.12-slim
WORKDIR /app
COPY requirements-postgres.txt .
RUN pip install --no-cache-dir -r requirements-postgres.txt
COPY api.py delivery.py operations.py pgqueue.py signing.py compose_receiver.py walkthrough.py ./
USER 65532:65532
