FROM python:3.11-slim

# Install system dependencies for xlsx processing
RUN apt-get update && apt-get install -y --no-install-recommends \
    gnumeric \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /airbyte/integration_code

# Copy shared modules first
COPY shared /airbyte/integration_code/shared

# Copy connector code
COPY source-seap-direct-purchases /airbyte/integration_code/connector

# Install Python dependencies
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
