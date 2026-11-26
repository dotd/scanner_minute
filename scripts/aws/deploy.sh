#!/usr/bin/env bash
# Full AWS deployment for scanner_minute.
#
# Does everything idempotently:
#   1. ECR login + repo create (if needed)
#   2. Build + push image (linux/amd64)
#   3. Infra: key pair, security group (22 from my IP, 80/443 open),
#      IAM role + instance profile, Elastic IP (tagged, reused)
#   4. Launch EC2 Ubuntu 24.04 instance if none tagged exists
#   5. Associate Elastic IP, print SITE_DOMAIN (dashed-IP.nip.io)
#   6. Prompt you to add the OAuth redirect URI in Google Cloud Console
#   7. SSH: install Docker + compose plugin, systemd unit for on-boot start
#   8. Rsync api_keys/, compose, Caddyfile; generate .env
#   9. docker compose pull + up -d
#
# Prereqs before running:
#   - aws CLI authenticated to the target account (us-east-1 by default)
#   - Docker running locally
#   - api_keys/polygon_api_key.txt
#   - api_keys/oauth.env (GOOGLE_CLIENT_ID, GOOGLE_CLIENT_SECRET, SESSION_SECRET)
#   - api_keys/allowed_emails.txt
#
# Usage:
#   ./scripts/aws/deploy.sh
#   SKIP_BUILD=1 ./scripts/aws/deploy.sh     # reuse current ECR image
set -euo pipefail

cd "$(dirname "$0")/../.."
source scripts/aws/_lib.sh

SKIP_BUILD="${SKIP_BUILD:-}"

# --- Sanity checks ----------------------------------------------------------
for f in api_keys/polygon_api_key.txt api_keys/oauth.env api_keys/allowed_emails.txt; do
    [[ -f "$f" ]] || { echo "ERROR: missing $f" >&2; exit 1; }
done

# Pull OAuth creds for later .env generation (we only need id/secret/session
# on the host; the callback URL is computed from SITE_DOMAIN).
# shellcheck disable=SC1091
set -a; source api_keys/oauth.env; set +a
for v in GOOGLE_CLIENT_ID GOOGLE_CLIENT_SECRET SESSION_SECRET; do
    [[ -n "${!v:-}" && "${!v}" != "replace_me"* ]] \
        || { echo "ERROR: $v is unset or still 'replace_me' in api_keys/oauth.env" >&2; exit 1; }
done

echo "============================================================"
echo "  AWS deploy"
echo "  Account:   ${AWS_ACCOUNT_ID}"
echo "  Region:    ${AWS_REGION}"
echo "  Image:     ${IMAGE_URI}"
echo "  Instance:  ${INSTANCE_TYPE} (tag: ${INSTANCE_NAME})"
echo "============================================================"

# --- Step 1: ECR auth + repo -----------------------------------------------
echo ""
echo "[1/9] ECR login..."
aws ecr get-login-password --region "${AWS_REGION}" \
    | docker login --username AWS --password-stdin "${ECR_URI}"

aws ecr describe-repositories --repository-names "${ECR_REPO_NAME}" --region "${AWS_REGION}" \
    >/dev/null 2>&1 \
    || aws ecr create-repository --repository-name "${ECR_REPO_NAME}" --region "${AWS_REGION}" >/dev/null

# --- Step 2: Build + push (unless SKIP_BUILD=1) ----------------------------
echo ""
echo "[2/9] Build + push image..."
if [[ -n "${SKIP_BUILD}" ]]; then
    echo "SKIP_BUILD=1 — reusing ${IMAGE_URI}"
else
    docker buildx build --platform linux/amd64 -t "${ECR_REPO_NAME}:${IMAGE_TAG}" --load .
    docker tag "${ECR_REPO_NAME}:${IMAGE_TAG}" "${IMAGE_URI}"
    docker push "${IMAGE_URI}"
fi

# --- Step 3: Key pair ------------------------------------------------------
echo ""
echo "[3/9] Key pair..."
if ! aws ec2 describe-key-pairs --key-names "${KEY_NAME}" --region "${AWS_REGION}" >/dev/null 2>&1; then
    echo "Creating key pair ${KEY_NAME}..."
    mkdir -p "$(dirname "${KEY_FILE}")"
    aws ec2 create-key-pair --key-name "${KEY_NAME}" --region "${AWS_REGION}" \
        --query KeyMaterial --output text > "${KEY_FILE}"
    chmod 400 "${KEY_FILE}"
    echo "Private key saved to ${KEY_FILE}"
elif [[ ! -f "${KEY_FILE}" ]]; then
    echo "ERROR: AWS key pair ${KEY_NAME} exists but local file ${KEY_FILE} is missing." >&2
    echo "Either recover the .pem or delete the AWS key and re-run." >&2
    exit 1
else
    echo "Key pair ${KEY_NAME} exists."
fi

# --- Step 4: Security group ------------------------------------------------
echo ""
echo "[4/9] Security group..."
SG_ID=$(aws ec2 describe-security-groups \
    --filters "Name=group-name,Values=${SECURITY_GROUP_NAME}" \
    --region "${AWS_REGION}" \
    --query "SecurityGroups[0].GroupId" --output text 2>/dev/null | sed 's/^None$//')

if [[ -z "${SG_ID}" ]]; then
    SG_ID=$(aws ec2 create-security-group \
        --group-name "${SECURITY_GROUP_NAME}" \
        --description "scanner_minute web + ssh" \
        --region "${AWS_REGION}" \
        --query GroupId --output text)
    echo "Created ${SG_ID}."
fi

MY_IP=$(curl -s https://checkip.amazonaws.com)
# Replace port-22 rules with the current IP only
EXISTING_22=$(aws ec2 describe-security-groups --group-ids "${SG_ID}" --region "${AWS_REGION}" \
    --query "SecurityGroups[0].IpPermissions[?FromPort==\`22\`].IpRanges[].CidrIp" --output text)
for cidr in ${EXISTING_22}; do
    [[ "${cidr}" == "${MY_IP}/32" ]] && continue
    aws ec2 revoke-security-group-ingress --group-id "${SG_ID}" \
        --protocol tcp --port 22 --cidr "${cidr}" --region "${AWS_REGION}" >/dev/null 2>&1 || true
done
aws ec2 authorize-security-group-ingress --group-id "${SG_ID}" \
    --protocol tcp --port 22 --cidr "${MY_IP}/32" --region "${AWS_REGION}" >/dev/null 2>&1 || true
for port in 80 443; do
    aws ec2 authorize-security-group-ingress --group-id "${SG_ID}" \
        --protocol tcp --port "${port}" --cidr "0.0.0.0/0" --region "${AWS_REGION}" \
        >/dev/null 2>&1 || true
done
echo "SG ${SG_ID}: SSH ${MY_IP}/32; HTTP/HTTPS world."

# --- Step 5: IAM role + instance profile -----------------------------------
echo ""
echo "[5/9] IAM..."
if ! aws iam get-role --role-name "${IAM_ROLE_NAME}" >/dev/null 2>&1; then
    aws iam create-role --role-name "${IAM_ROLE_NAME}" \
        --assume-role-policy-document '{
            "Version": "2012-10-17",
            "Statement": [{"Effect":"Allow","Principal":{"Service":"ec2.amazonaws.com"},"Action":"sts:AssumeRole"}]
        }' >/dev/null
    aws iam attach-role-policy --role-name "${IAM_ROLE_NAME}" \
        --policy-arn arn:aws:iam::aws:policy/AmazonEC2ContainerRegistryReadOnly
fi
if ! aws iam get-instance-profile --instance-profile-name "${IAM_INSTANCE_PROFILE_NAME}" >/dev/null 2>&1; then
    aws iam create-instance-profile --instance-profile-name "${IAM_INSTANCE_PROFILE_NAME}" >/dev/null
    aws iam add-role-to-instance-profile \
        --instance-profile-name "${IAM_INSTANCE_PROFILE_NAME}" \
        --role-name "${IAM_ROLE_NAME}"
    sleep 10  # propagation
fi
echo "Role ${IAM_ROLE_NAME} ready."

# --- Step 6: Elastic IP ----------------------------------------------------
echo ""
echo "[6/9] Elastic IP..."
EIP_ALLOC=$(find_eip_allocation)
if [[ -z "${EIP_ALLOC}" ]]; then
    EIP_ALLOC=$(aws ec2 allocate-address --domain vpc --region "${AWS_REGION}" \
        --query AllocationId --output text)
    aws ec2 create-tags --region "${AWS_REGION}" \
        --resources "${EIP_ALLOC}" \
        --tags "Key=Name,Value=${EIP_TAG_NAME}" >/dev/null
    echo "Allocated Elastic IP (${EIP_ALLOC})."
fi
PUBLIC_IP=$(find_eip_address)
echo "Elastic IP: ${PUBLIC_IP} (${EIP_ALLOC})"

# --- Step 7: EC2 launch or reuse -------------------------------------------
echo ""
echo "[7/9] EC2 instance..."
INSTANCE_ID=$(find_instance_id)
if [[ -z "${INSTANCE_ID}" ]]; then
    # Latest Ubuntu 24.04 LTS amd64 AMI from Canonical
    AMI_ID=$(aws ec2 describe-images --region "${AWS_REGION}" \
        --owners 099720109477 \
        --filters "Name=name,Values=ubuntu/images/hvm-ssd-gp3/ubuntu-noble-24.04-amd64-server-*" \
                  "Name=state,Values=available" \
        --query "sort_by(Images, &CreationDate)[-1].ImageId" --output text)
    [[ -n "${AMI_ID}" && "${AMI_ID}" != "None" ]] || { echo "ERROR: no Ubuntu AMI found" >&2; exit 1; }
    echo "Launching ${INSTANCE_TYPE} from ${AMI_ID}..."
    INSTANCE_ID=$(aws ec2 run-instances \
        --image-id "${AMI_ID}" \
        --instance-type "${INSTANCE_TYPE}" \
        --key-name "${KEY_NAME}" \
        --security-group-ids "${SG_ID}" \
        --iam-instance-profile "Name=${IAM_INSTANCE_PROFILE_NAME}" \
        --block-device-mappings "[{\"DeviceName\":\"/dev/sda1\",\"Ebs\":{\"VolumeSize\":${VOLUME_SIZE_GB},\"VolumeType\":\"gp3\"}}]" \
        --tag-specifications "ResourceType=instance,Tags=[{Key=Name,Value=${INSTANCE_NAME}}]" \
        --region "${AWS_REGION}" \
        --query "Instances[0].InstanceId" --output text)
    echo "Launched ${INSTANCE_ID}, waiting for running state..."
    aws ec2 wait instance-running --instance-ids "${INSTANCE_ID}" --region "${AWS_REGION}"
else
    STATE=$(aws ec2 describe-instances --instance-ids "${INSTANCE_ID}" --region "${AWS_REGION}" \
        --query "Reservations[0].Instances[0].State.Name" --output text)
    if [[ "${STATE}" == "stopped" ]]; then
        echo "Instance ${INSTANCE_ID} is stopped — starting..."
        aws ec2 start-instances --instance-ids "${INSTANCE_ID}" --region "${AWS_REGION}" >/dev/null
        aws ec2 wait instance-running --instance-ids "${INSTANCE_ID}" --region "${AWS_REGION}"
    else
        echo "Reusing instance ${INSTANCE_ID} (state=${STATE})."
    fi
fi

# Associate EIP (idempotent — re-associate is fine)
aws ec2 associate-address --region "${AWS_REGION}" \
    --instance-id "${INSTANCE_ID}" \
    --allocation-id "${EIP_ALLOC}" \
    --allow-reassociation >/dev/null

SITE_DOMAIN="$(ip_to_dashed "${PUBLIC_IP}").nip.io"
echo ""
echo "============================================================"
echo "  Public IP:      ${PUBLIC_IP}"
echo "  SITE_DOMAIN:    ${SITE_DOMAIN}"
echo "  Expected URL:   https://${SITE_DOMAIN}/"
echo "  OAuth redirect: https://${SITE_DOMAIN}/auth/google/callback"
echo "============================================================"

if [[ -z "${SKIP_OAUTH_PROMPT:-}" ]]; then
    echo ""
    echo "Before proceeding, add this redirect URI to the OAuth 2.0 client at"
    echo "  https://console.cloud.google.com/apis/credentials"
    echo "and update OAUTH_CALLBACK_URL in api_keys/oauth.env if you care about"
    echo "local consistency."
    read -r -p "Press Enter once the Google Cloud Console is updated... " _
fi

# --- Step 8: Wait for SSH, install Docker, sync files ----------------------
echo ""
echo "[8/9] Provisioning host..."
for i in $(seq 1 30); do
    if ssh ${SSH_OPTS} -o ConnectTimeout=5 ${REMOTE_USER}@"${PUBLIC_IP}" "echo ready" >/dev/null 2>&1; then
        break
    fi
    echo "  ssh attempt ${i}/30..."; sleep 10
done

ssh ${SSH_OPTS} ${REMOTE_USER}@"${PUBLIC_IP}" bash -s <<'REMOTE_BOOTSTRAP'
set -euo pipefail
if ! command -v docker >/dev/null; then
    curl -fsSL https://get.docker.com | sudo sh
    sudo usermod -aG docker ubuntu
fi
if ! docker compose version >/dev/null 2>&1; then
    sudo apt-get install -y docker-compose-plugin
fi
mkdir -p /home/ubuntu/scanner_minute/{api_keys,data,logs}

# Systemd unit to bring the stack up at boot.
sudo tee /etc/systemd/system/scanner-minute.service >/dev/null <<'UNIT'
[Unit]
Description=scanner_minute docker compose
Requires=docker.service
After=docker.service network-online.target

[Service]
Type=oneshot
RemainAfterExit=yes
WorkingDirectory=/home/ubuntu/scanner_minute
ExecStart=/usr/bin/docker compose up -d
ExecStop=/usr/bin/docker compose down

[Install]
WantedBy=multi-user.target
UNIT
sudo systemctl daemon-reload
sudo systemctl enable scanner-minute.service
REMOTE_BOOTSTRAP

echo "Rsyncing config + secrets..."
rsync -az -e "ssh ${SSH_OPTS}" \
    docker/aws/compose.yml \
    docker/aws/Caddyfile \
    ${REMOTE_USER}@"${PUBLIC_IP}":"${REMOTE_DIR}/"
ssh ${SSH_OPTS} ${REMOTE_USER}@"${PUBLIC_IP}" "mv ${REMOTE_DIR}/compose.yml ${REMOTE_DIR}/docker-compose.yml 2>/dev/null || true"

rsync -az --delete -e "ssh ${SSH_OPTS}" \
    api_keys/polygon_api_key.txt \
    api_keys/allowed_emails.txt \
    ${REMOTE_USER}@"${PUBLIC_IP}":"${REMOTE_DIR}/api_keys/"

# Generate .env on the host — contains creds, never checked in.
ssh ${SSH_OPTS} ${REMOTE_USER}@"${PUBLIC_IP}" "cat > ${REMOTE_DIR}/.env <<EOF
IMAGE_URI=${IMAGE_URI}
SITE_DOMAIN=${SITE_DOMAIN}
GOOGLE_CLIENT_ID=${GOOGLE_CLIENT_ID}
GOOGLE_CLIENT_SECRET=${GOOGLE_CLIENT_SECRET}
SESSION_SECRET=${SESSION_SECRET}
CADDY_ACME_EMAIL=${CADDY_ACME_EMAIL}
EOF
chmod 600 ${REMOTE_DIR}/.env"

# --- Step 9: ECR login + compose up ----------------------------------------
echo ""
echo "[9/9] Starting containers..."
ssh ${SSH_OPTS} ${REMOTE_USER}@"${PUBLIC_IP}" bash -s <<REMOTE_UP
set -euo pipefail
cd ${REMOTE_DIR}
aws ecr get-login-password --region ${AWS_REGION} \
    | sudo docker login --username AWS --password-stdin ${ECR_URI}
sudo docker compose pull
sudo docker compose up -d
sleep 3
sudo docker compose ps
REMOTE_UP

echo ""
echo "============================================================"
echo "  DEPLOY COMPLETE"
echo "  URL:  https://${SITE_DOMAIN}/"
echo "  IP:   ${PUBLIC_IP}"
echo ""
echo "  Caddy may take ~30-60s to issue the Let's Encrypt cert."
echo "  First request after that should succeed."
echo ""
echo "  Tail logs:   ./scripts/aws/check.sh logs"
echo "  SSH in:      ./scripts/aws/check.sh ssh"
echo "  Update:      ./scripts/aws/update.sh"
echo "  Tear down:   ./scripts/aws/destroy.sh"
echo "============================================================"
