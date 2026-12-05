FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY gateway_pkg /app/gateway_pkg

ENV GATEWAY_GENERATION=old \
    H2_HOST=0.0.0.0 \
    H2_PORT=8443 \
    ADMIN_HOST=0.0.0.0 \
    ADMIN_PORT=8444 \
    LEDGER_DB=/data/ledger.db

VOLUME ["/data"]
EXPOSE 8443 8444

# 容器内直接运行；h2 端口为 h2c prior-knowledge，管理端口为 HTTP/1.1 FastAPI。
CMD ["python", "-m", "gateway_pkg.main"]
