#!/usr/bin/env bash
# Inspect/manage a running deployment.
#
# Usage:
#   ./scripts/aws/check.sh              # print status
#   ./scripts/aws/check.sh logs         # tail app + caddy logs
#   ./scripts/aws/check.sh logs app     # tail only app
#   ./scripts/aws/check.sh logs caddy   # tail only caddy
#   ./scripts/aws/check.sh ssh          # ssh into the instance
#   ./scripts/aws/check.sh restart      # docker compose restart on host
set -euo pipefail

cd "$(dirname "$0")/../.."
source scripts/aws/_lib.sh

CMD="${1:-status}"
SHIFT_COUNT=0
if [[ $# -gt 0 ]]; then shift; fi

INSTANCE_ID=$(find_instance_id)
PUBLIC_IP=$(find_eip_address)

case "${CMD}" in
    status)
        if [[ -z "${INSTANCE_ID}" ]]; then
            echo "No tagged instance (${INSTANCE_NAME}) found."
            exit 0
        fi
        STATE=$(aws ec2 describe-instances --instance-ids "${INSTANCE_ID}" --region "${AWS_REGION}" \
            --query "Reservations[0].Instances[0].State.Name" --output text)
        SITE_DOMAIN="$(ip_to_dashed "${PUBLIC_IP:-0.0.0.0}").nip.io"
        echo "Instance:    ${INSTANCE_ID} (${STATE})"
        echo "Public IP:   ${PUBLIC_IP:-<none>}"
        echo "SITE_DOMAIN: ${SITE_DOMAIN}"
        echo "URL:         https://${SITE_DOMAIN}/"
        if [[ "${STATE}" == "running" && -n "${PUBLIC_IP}" ]]; then
            echo ""
            echo "--- docker compose ps ---"
            ssh ${SSH_OPTS} -o ConnectTimeout=5 ${REMOTE_USER}@"${PUBLIC_IP}" \
                "cd ${REMOTE_DIR} && sudo docker compose ps" 2>/dev/null \
                || echo "(ssh unavailable yet — instance still booting?)"
        fi
        ;;
    logs)
        [[ -n "${PUBLIC_IP}" ]] || { echo "no instance" >&2; exit 1; }
        svc="${1:-}"
        ssh ${SSH_OPTS} ${REMOTE_USER}@"${PUBLIC_IP}" \
            "cd ${REMOTE_DIR} && sudo docker compose logs -f --tail=200 ${svc}"
        ;;
    ssh)
        [[ -n "${PUBLIC_IP}" ]] || { echo "no instance" >&2; exit 1; }
        exec ssh ${SSH_OPTS} ${REMOTE_USER}@"${PUBLIC_IP}"
        ;;
    restart)
        [[ -n "${PUBLIC_IP}" ]] || { echo "no instance" >&2; exit 1; }
        ssh ${SSH_OPTS} ${REMOTE_USER}@"${PUBLIC_IP}" \
            "cd ${REMOTE_DIR} && sudo docker compose restart && sudo docker compose ps"
        ;;
    *)
        echo "Usage: $0 [status|logs [app|caddy]|ssh|restart]" >&2
        exit 2
        ;;
esac
