FROM python:3.12-slim
COPY deploy/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
WORKDIR /app
ENV PYTHONPATH=/app PYTHONUNBUFFERED=1
COPY exectable /app/exectable
