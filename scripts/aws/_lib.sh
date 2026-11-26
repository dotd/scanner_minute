# Shared helpers for scripts/aws/*.sh. Source from the repo root.
# Not directly executable.

set -euo pipefail
export AWS_PAGER=""

CONFIG_FILE="${CONFIG_FILE:-configs/aws.yaml}"

if [[ ! -f "${CONFIG_FILE}" ]]; then
    echo "ERROR: ${CONFIG_FILE} not found. Run from repo root." >&2
    exit 1
fi

# yaml_get aws.region  →  us-east-1
yaml_get() {
    python3 -c "
import yaml, sys
with open('${CONFIG_FILE}') as f:
    cfg = yaml.safe_load(f)
val = cfg
for k in '$1'.split('.'):
    val = val[k]
print(val)
"
}

AWS_REGION=$(yaml_get "aws.region")
ECR_REPO_NAME=$(yaml_get "ecr.repo_name")
IMAGE_TAG=$(yaml_get "ecr.image_tag")
INSTANCE_TYPE=$(yaml_get "ec2.instance_type")
KEY_BASE_NAME=$(yaml_get "ec2.key_name")
SECURITY_GROUP_NAME=$(yaml_get "ec2.security_group_name")
VOLUME_SIZE_GB=$(yaml_get "ec2.volume_size_gb")
INSTANCE_NAME=$(yaml_get "ec2.instance_name")
IAM_ROLE_NAME=$(yaml_get "iam.role_name")
IAM_INSTANCE_PROFILE_NAME=$(yaml_get "iam.instance_profile_name")
EIP_TAG_NAME=$(yaml_get "eip.tag_name")
CADDY_ACME_EMAIL=$(yaml_get "caddy.acme_email")

AWS_ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
KEY_NAME="${KEY_BASE_NAME}-${AWS_ACCOUNT_ID}"
KEY_FILE="${HOME}/.ssh/${KEY_NAME}.pem"
ECR_URI="${AWS_ACCOUNT_ID}.dkr.ecr.${AWS_REGION}.amazonaws.com"
IMAGE_URI="${ECR_URI}/${ECR_REPO_NAME}:${IMAGE_TAG}"

SSH_OPTS="-o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR -i ${KEY_FILE}"
REMOTE_USER="ubuntu"
REMOTE_DIR="/home/${REMOTE_USER}/scanner_minute"

# ip_to_dashed 34.201.5.12  →  34-201-5-12
ip_to_dashed() { echo "${1//./-}"; }

# Find the current running/pending instance id by tag (empty if none).
find_instance_id() {
    aws ec2 describe-instances \
        --region "${AWS_REGION}" \
        --filters "Name=tag:Name,Values=${INSTANCE_NAME}" \
                  "Name=instance-state-name,Values=pending,running,stopping,stopped" \
        --query "Reservations[0].Instances[0].InstanceId" \
        --output text 2>/dev/null | sed 's/^None$//'
}

# Find the tagged Elastic IP allocation (empty if none).
find_eip_allocation() {
    aws ec2 describe-addresses \
        --region "${AWS_REGION}" \
        --filters "Name=tag:Name,Values=${EIP_TAG_NAME}" \
        --query "Addresses[0].AllocationId" \
        --output text 2>/dev/null | sed 's/^None$//'
}

find_eip_address() {
    aws ec2 describe-addresses \
        --region "${AWS_REGION}" \
        --filters "Name=tag:Name,Values=${EIP_TAG_NAME}" \
        --query "Addresses[0].PublicIp" \
        --output text 2>/dev/null | sed 's/^None$//'
}
