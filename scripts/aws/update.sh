#!/usr/bin/env bash
# Fast path: build + push image + pull + restart containers on the instance.
# Reuses existing infra (SG, EC2, EIP). Does NOT re-provision.
#
# Usage:  ./scripts/aws/update.sh
set -euo pipefail

cd "$(dirname "$0")/../.."
source scripts/aws/_lib.sh

INSTANCE_ID=$(find_instance_id)
PUBLIC_IP=$(find_eip_address)
if [[ -z "${INSTANCE_ID}" || -z "${PUBLIC_IP}" ]]; then
    echo "ERROR: instance or EIP not found. Run scripts/aws/deploy.sh first." >&2
    exit 1
fi

echo "[1/3] Build + push ${IMAGE_URI}..."
aws ecr get-login-password --region "${AWS_REGION}" \
    | docker login --username AWS --password-stdin "${ECR_URI}"
docker buildx build --platform linux/amd64 -t "${ECR_REPO_NAME}:${IMAGE_TAG}" --load .
docker tag "${ECR_REPO_NAME}:${IMAGE_TAG}" "${IMAGE_URI}"
docker push "${IMAGE_URI}"

echo ""
echo "[2/3] Re-rsync compose + Caddyfile in case they changed..."
rsync -az -e "ssh ${SSH_OPTS}" \
    docker/aws/compose.yml \
    docker/aws/Caddyfile \
    ${REMOTE_USER}@"${PUBLIC_IP}":"${REMOTE_DIR}/"
ssh ${SSH_OPTS} ${REMOTE_USER}@"${PUBLIC_IP}" \
    "mv ${REMOTE_DIR}/compose.yml ${REMOTE_DIR}/docker-compose.yml 2>/dev/null || true"

echo ""
echo "[3/3] Pull + restart on host..."
ssh ${SSH_OPTS} ${REMOTE_USER}@"${PUBLIC_IP}" bash -s <<REMOTE
set -euo pipefail
cd ${REMOTE_DIR}
aws ecr get-login-password --region ${AWS_REGION} \
    | sudo docker login --username AWS --password-stdin ${ECR_URI}
sudo docker compose pull
sudo docker compose up -d
sudo docker compose ps
REMOTE

SITE_DOMAIN="$(ip_to_dashed "${PUBLIC_IP}").nip.io"
echo ""
echo "Updated. https://${SITE_DOMAIN}/"
