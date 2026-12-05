FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY relay_pkg /app/relay_pkg

ENV RELAY_HOST=0.0.0.0 \
    RELAY_PORT=8080 \
    OLD_H2_URL=http://gateway-old:8443 \
    NEW_H2_URL=http://gateway-new:8443 \
    OLD_ADMIN_URL=http://gateway-old:8444 \
    NEW_ADMIN_URL=http://gateway-new:8444 \
    CI_PROBE_TIMEOUT_SECONDS=3.0 \
    CI_PING_ACK_TTL_SECONDS=30.0

EXPOSE 8080

CMD ["python", "-m", "relay_pkg.main"]
