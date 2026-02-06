FROM python:3.11-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
    gnumeric \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /airbyte/integration_code

COPY shared /airbyte/integration_code/shared
COPY source-seap-contracts /airbyte/integration_code/connector

RUN pip install --no-cache-dir \
    airbyte-cdk>=0.58.0 \
    polars>=1.0.0 \
    openpyxl>=3.1.0 \
    xlsx2csv>=0.8.1 \
    pydantic>=2.0.0 \
    requests>=2.31.0

WORKDIR /airbyte/integration_code/connector

ENV AIRBYTE_ENTRYPOINT="python /airbyte/integration_code/connector/main.py"
ENTRYPOINT ["python", "/airbyte/integration_code/connector/main.py"]
