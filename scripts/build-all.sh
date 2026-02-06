#!/bin/bash
# Build all Airbyte connector Docker images
set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"

REGISTRY="${REGISTRY:-ghcr.io/ursuad}"
TAG="${TAG:-latest}"

CONNECTORS=(
    "source-seap-direct-purchases"
    "source-seap-contracts"
    "source-onrc-companies"
    "source-onrc-legal-reps"
)

echo "Building all connectors..."
echo "Registry: ${REGISTRY}"
echo "Tag: ${TAG}"
echo ""

cd "${ROOT_DIR}"

for connector in "${CONNECTORS[@]}"; do
    echo "=========================================="
    echo "Building ${connector}..."
    echo "=========================================="

    docker build \
        -t "${REGISTRY}/${connector}:${TAG}" \
        -f "${connector}/Dockerfile" \
        .

    echo "✓ Built ${REGISTRY}/${connector}:${TAG}"
    echo ""
done

echo "All connectors built successfully!"
echo ""
echo "Images:"
for connector in "${CONNECTORS[@]}"; do
    echo "  - ${REGISTRY}/${connector}:${TAG}"
done
