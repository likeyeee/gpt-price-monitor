FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    HOME=/data

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates default-mysql-client gosu \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 app \
    && useradd --uid 10001 --gid app --home-dir /data --no-create-home app

WORKDIR /app
COPY requirements.txt ./
RUN python -m pip install --no-cache-dir -r requirements.txt

COPY app/ ./
COPY scripts/ ./scripts/
COPY docker-entrypoint.sh /usr/local/bin/gpt-entrypoint
RUN chmod 0755 /usr/local/bin/gpt-entrypoint

EXPOSE 8898
ENTRYPOINT ["gpt-entrypoint"]
CMD ["gunicorn", "--bind", "0.0.0.0:8898", "--workers", "2", "--threads", "4", "--worker-class", "gthread", "--timeout", "30", "--graceful-timeout", "20", "--keep-alive", "5", "--max-requests", "2000", "--max-requests-jitter", "200", "--access-logfile", "-", "--error-logfile", "-", "gpt_web:app"]
