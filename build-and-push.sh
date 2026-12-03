#!/usr/bin/env bash
set -euo pipefail

# Multi-architecture Docker Hub build & push script for MacBook (Apple Silicon arm64 + Intel amd64)
if [ -z "${DOCKERHUB_USERNAME:-}" ]; then
  echo "Usage: DOCKERHUB_USERNAME=<your-dockerhub-user> [IMAGE_TAG=latest] ./build-and-push.sh"
  exit 1
fi

TAG="${IMAGE_TAG:-latest}"
PLATFORMS="${PLATFORMS:-linux/arm64,linux/amd64}"
BUILDER_NAME="notif-multiarch-builder"

if ! docker buildx inspect "$BUILDER_NAME" >/dev/null 2>&1; then
  docker buildx create --name "$BUILDER_NAME" --driver docker-container --use
else
  docker buildx use "$BUILDER_NAME"
fi

build_and_push() {
  local name="$1"
  local dockerfile="$2"
  echo "==> Building & pushing ${DOCKERHUB_USERNAME}/${name}:${TAG} (${PLATFORMS})"
  docker buildx build \
    --platform "$PLATFORMS" \
    -f "$dockerfile" \
    -t "${DOCKERHUB_USERNAME}/${name}:${TAG}" \
    --push \
    .
}

build_and_push "notif-ingestion-api" "services/ingestion_api/Dockerfile"
build_and_push "notif-outbox-evaluator" "services/outbox_evaluator/Dockerfile"
build_and_push "notif-delivery-worker" "services/delivery_worker/Dockerfile"
build_and_push "notif-analytics-consumer" "services/analytics_consumer/Dockerfile"
build_and_push "notif-admin-portal" "services/admin_portal/Dockerfile"
build_and_push "notif-monitoring-dashboard" "services/monitoring_dashboard/Dockerfile"
build_and_push "notif-receiver" "services/receivers/Dockerfile"

echo ""
echo "All images pushed to Docker Hub under ${DOCKERHUB_USERNAME}/*:${TAG}"
echo "To run on any MacBook using the pushed images:"
echo "  DOCKERHUB_USERNAME=${DOCKERHUB_USERNAME} IMAGE_TAG=${TAG} docker compose pull && docker compose up -d"
