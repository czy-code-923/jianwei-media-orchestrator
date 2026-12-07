ARG PYTHON_IMAGE=python:3.13-slim
FROM ${PYTHON_IMAGE}
WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends ffmpeg fonts-noto-cjk chromium chromium-sandbox xvfb xauth && rm -rf /var/lib/apt/lists/*
COPY pyproject.toml ./
COPY LICENSE NOTICE ./
COPY LICENSES ./LICENSES
COPY orchestrator ./orchestrator
RUN pip install --no-cache-dir . && useradd -u 10004 -m jianwei
USER 10004:10004
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
CMD ["uvicorn","orchestrator.api:app","--host","0.0.0.0","--port","8080","--no-access-log","--proxy-headers","--forwarded-allow-ips=*"]
