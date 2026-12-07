FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY app /app/app
COPY scripts /workspace/scripts

EXPOSE 8000

# 默认启动 Web 演练台；echo / forwarder 由 docker-compose 以不同 command 启动。
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
