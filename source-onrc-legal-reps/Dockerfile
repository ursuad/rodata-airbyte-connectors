FROM python:3.11-slim

WORKDIR /airbyte/integration_code

COPY shared /airbyte/integration_code/shared
COPY source-onrc-legal-reps /airbyte/integration_code/connector

RUN pip install --no-cache-dir \
    airbyte-cdk>=0.58.0 \
    polars>=1.0.0 \
    pydantic>=2.0.0 \
    requests>=2.31.0

WORKDIR /airbyte/integration_code/connector

ENV AIRBYTE_ENTRYPOINT="python /airbyte/integration_code/connector/main.py"
ENTRYPOINT ["python", "/airbyte/integration_code/connector/main.py"]
