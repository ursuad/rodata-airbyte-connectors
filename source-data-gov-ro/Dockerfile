FROM python:3.11-slim

WORKDIR /airbyte/integration_code

# Install system dependencies for openpyxl and other packages
# gnumeric provides ssconvert for memory-efficient XLSX->CSV conversion of large files
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    libffi-dev \
    gnumeric \
    && rm -rf /var/lib/apt/lists/*

# Copy requirements first for better caching
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy source code
COPY . .

# Set Python path to find our modules
ENV PYTHONPATH=/airbyte/integration_code

# Airbyte entrypoint
ENV AIRBYTE_ENTRYPOINT="python /airbyte/integration_code/main.py"
ENTRYPOINT ["python", "/airbyte/integration_code/main.py"]

LABEL io.airbyte.version=0.1.0
LABEL io.airbyte.name=source-data-gov-ro
