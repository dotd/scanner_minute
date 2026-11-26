#!/usr/bin/env bash
# Tear down the scanner_minute AWS deployment.
#
# By default: terminates the EC2 instance and releases the Elastic IP.
# Optional flags:
#   --keep-eip   keep the EIP allocated (so the URL doesn't change next deploy)
#   --delete-sg  also delete the security group
#   --delete-iam also delete the IAM role + instance profile
#   --delete-ecr also delete the ECR repo (and all images in it)
#
# Usage:
#   ./scripts/aws/destroy.sh
#   ./scripts/aws/destroy.sh --keep-eip
#   ./scripts/aws/destroy.sh --delete-sg --delete-iam --delete-ecr
set -euo pipefail

cd "$(dirname "$0")/../.."
source scripts/aws/_lib.sh

KEEP_EIP=0
DELETE_SG=0
DELETE_IAM=0
DELETE_ECR=0
for arg in "$@"; do
    case "$arg" in
        --keep-eip) KEEP_EIP=1 ;;
        --delete-sg) DELETE_SG=1 ;;
        --delete-iam) DELETE_IAM=1 ;;
        --delete-ecr) DELETE_ECR=1 ;;
        *) echo "Unknown flag: $arg" >&2; exit 2 ;;
    esac
done

echo "Scanner_minute teardown in ${AWS_REGION} (account ${AWS_ACCOUNT_ID})"
echo "  keep EIP:     $([[ $KEEP_EIP -eq 1 ]] && echo yes || echo no — will release)"
echo "  delete SG:    $([[ $DELETE_SG -eq 1 ]] && echo yes || echo no)"
echo "  delete IAM:   $([[ $DELETE_IAM -eq 1 ]] && echo yes || echo no)"
echo "  delete ECR:   $([[ $DELETE_ECR -eq 1 ]] && echo yes || echo no)"
read -r -p "Proceed? [y/N] " ans
[[ "${ans}" == "y" || "${ans}" == "Y" ]] || { echo "aborted"; exit 0; }

# --- Instance -------------------------------------------------------------
INSTANCE_ID=$(find_instance_id)
if [[ -n "${INSTANCE_ID}" ]]; then
    echo "Terminating ${INSTANCE_ID}..."
    aws ec2 terminate-instances --instance-ids "${INSTANCE_ID}" --region "${AWS_REGION}" >/dev/null
    aws ec2 wait instance-terminated --instance-ids "${INSTANCE_ID}" --region "${AWS_REGION}"
else
    echo "No tagged instance."
fi

# --- Elastic IP -----------------------------------------------------------
EIP_ALLOC=$(find_eip_allocation)
if [[ -n "${EIP_ALLOC}" ]]; then
    if [[ ${KEEP_EIP} -eq 1 ]]; then
        echo "Keeping EIP ${EIP_ALLOC} ($(find_eip_address))."
    else
        echo "Releasing EIP ${EIP_ALLOC}..."
        aws ec2 release-address --allocation-id "${EIP_ALLOC}" --region "${AWS_REGION}"
    fi
fi

# --- Security group -------------------------------------------------------
if [[ ${DELETE_SG} -eq 1 ]]; then
    SG_ID=$(aws ec2 describe-security-groups --region "${AWS_REGION}" \
        --filters "Name=group-name,Values=${SECURITY_GROUP_NAME}" \
        --query "SecurityGroups[0].GroupId" --output text 2>/dev/null | sed 's/^None$//')
    if [[ -n "${SG_ID}" ]]; then
        echo "Deleting SG ${SG_ID}..."
        aws ec2 delete-security-group --group-id "${SG_ID}" --region "${AWS_REGION}"
    fi
fi

# --- IAM ------------------------------------------------------------------
if [[ ${DELETE_IAM} -eq 1 ]]; then
    if aws iam get-instance-profile --instance-profile-name "${IAM_INSTANCE_PROFILE_NAME}" >/dev/null 2>&1; then
        aws iam remove-role-from-instance-profile \
            --instance-profile-name "${IAM_INSTANCE_PROFILE_NAME}" \
            --role-name "${IAM_ROLE_NAME}" 2>/dev/null || true
        aws iam delete-instance-profile --instance-profile-name "${IAM_INSTANCE_PROFILE_NAME}"
    fi
    if aws iam get-role --role-name "${IAM_ROLE_NAME}" >/dev/null 2>&1; then
        aws iam detach-role-policy --role-name "${IAM_ROLE_NAME}" \
            --policy-arn arn:aws:iam::aws:policy/AmazonEC2ContainerRegistryReadOnly 2>/dev/null || true
        aws iam delete-role --role-name "${IAM_ROLE_NAME}"
    fi
fi

# --- ECR ------------------------------------------------------------------
if [[ ${DELETE_ECR} -eq 1 ]]; then
    aws ecr delete-repository --repository-name "${ECR_REPO_NAME}" \
        --region "${AWS_REGION}" --force 2>/dev/null || true
fi

echo ""
echo "Teardown complete."
