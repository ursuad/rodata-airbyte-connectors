# RO Data Airbyte Connectors

Custom Airbyte source connectors for ingesting Romanian public data from data.gov.ro.

## Connectors

| Connector | Description | Docker Image |
|-----------|-------------|--------------|
| `source-seap-direct-purchases` | SEAP direct purchases (achizitii directe) | `ghcr.io/ursuad/source-seap-direct-purchases` |
| `source-seap-contracts` | SEAP awarded contracts | `ghcr.io/ursuad/source-seap-contracts` |
| `source-onrc-companies` | ONRC registered companies | `ghcr.io/ursuad/source-onrc-companies` |
| `source-onrc-legal-reps` | ONRC legal representatives | `ghcr.io/ursuad/source-onrc-legal-reps` |

## Architecture

Each connector follows the single-dataset pattern:
- One connector per dataset type
- Independent configuration and scheduling
- Shared utilities in the `shared/` directory

```
.
├── shared/                          # Shared library
│   ├── base_stream.py              # Base stream with XLSX/CSV streaming
│   ├── ckan_client.py              # CKAN API client
│   └── normalizers.py              # Data normalization utilities
│
├── source-seap-direct-purchases/   # SEAP Direct Purchases
├── source-seap-contracts/          # SEAP Awarded Contracts
├── source-onrc-companies/          # ONRC Companies
└── source-onrc-legal-reps/         # ONRC Legal Representatives
```

## Building Docker Images

```bash
# Build all connectors
./scripts/build-all.sh

# Build a specific connector
docker build -t source-seap-direct-purchases:latest \
  -f source-seap-direct-purchases/Dockerfile .
```

## Pushing to GitHub Container Registry

```bash
# Login to GHCR
echo $GITHUB_TOKEN | docker login ghcr.io -u USERNAME --password-stdin

# Push all images
./scripts/push-all.sh
```

## Registering in Airbyte

1. Go to Airbyte UI → Settings → Sources
2. Click "New Connector"
3. Enter the Docker image: `ghcr.io/ursuad/source-seap-direct-purchases:latest`
4. Configure and save

## Configuration Options

### SEAP Connectors

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `start_year` | integer | 2025 | Start year for data sync |
| `end_year` | integer | 2025 | End year for data sync |
| `quarters` | array | ["Q1","Q2","Q3","Q4"] | Quarters to include |
| `ckan_base_url` | string | https://data.gov.ro | CKAN API URL |

### ONRC Connectors

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `ckan_base_url` | string | https://data.gov.ro | CKAN API URL |

## Data Source

All data is sourced from [data.gov.ro](https://data.gov.ro), Romania's open data portal.

## License

MIT
