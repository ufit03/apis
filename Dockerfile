FROM python:3.12-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    ca-certificates \
    swig \
    wget \
    unzip \
    && wget -q https://github.com/joan2937/lg/archive/master.zip -O /tmp/lg.zip \
    && unzip -q /tmp/lg.zip -d /tmp \
    && make -C /tmp/lg-master \
    && make -C /tmp/lg-master install \
    && ldconfig \
    && rm -rf /tmp/lg.zip /tmp/lg-master /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app/ ./app/

EXPOSE 8000

CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
