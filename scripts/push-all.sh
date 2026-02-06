#!/bin/bash
# Push all Airbyte connector Docker images to registry
set -e

REGISTRY="${REGISTRY:-ghcr.io/ursuad}"
TAG="${TAG:-latest}"

CONNECTORS=(
    "source-seap-direct-purchases"
    "source-seap-contracts"
    "source-onrc-companies"
    "source-onrc-legal-reps"
)

echo "Pushing all connectors to ${REGISTRY}..."
echo ""

for connector in "${CONNECTORS[@]}"; do
    echo "Pushing ${connector}..."
    docker push "${REGISTRY}/${connector}:${TAG}"
    echo "✓ Pushed ${REGISTRY}/${connector}:${TAG}"
    echo ""
done

echo "All connectors pushed successfully!"
