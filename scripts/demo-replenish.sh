#!/usr/bin/env bash
set -euo pipefail

REGION="ca-central-1"
CLUSTER="tablepulse-dev-application"
TASK_DEFINITION="tablepulse-dev-backend-api"
CONTAINER="backend-api"
SUBNETS="subnet-0d5d39722234544e0,subnet-045980449747c1504"
SECURITY_GROUP="sg-0d3a84169c8f9e559"
BACKEND_URL="http://internal-tablepulse-dev-backend-1092448782.ca-central-1.elb.amazonaws.com"
LOG_GROUP="/ecs/tablepulse-dev/backend-api"
DEMO_RUN_ID="${1:-demo-final-$(date -u +%Y%m%dT%H%M%SZ)}"

for command in aws jq; do
  command -v "${command}" >/dev/null || {
    echo "ERROR: ${command} is required" >&2
    exit 1
  }
done

run_pass() {
  local pass="$1"
  local override task_arn task_id result exit_code reason log_stream
  override="$(jq -cn \
    --arg container "${CONTAINER}" \
    --arg base_url "${BACKEND_URL}" \
    --arg run_id "${DEMO_RUN_ID}" \
    '{containerOverrides:[{name:$container,command:["python","backend/scripts/demo_e2e.py","replenish","--base-url",$base_url,"--demo-run-id",$run_id]}]}')"

  echo "Starting replenishment pass ${pass}/2 for ${DEMO_RUN_ID}"
  task_arn="$(aws ecs run-task \
    --cluster "${CLUSTER}" \
    --task-definition "${TASK_DEFINITION}" \
    --launch-type FARGATE \
    --network-configuration "awsvpcConfiguration={subnets=[${SUBNETS}],securityGroups=[${SECURITY_GROUP}],assignPublicIp=ENABLED}" \
    --overrides "${override}" \
    --region "${REGION}" \
    --query 'tasks[0].taskArn' \
    --output text)"

  if [[ -z "${task_arn}" || "${task_arn}" == "None" ]]; then
    echo "ERROR: ECS did not start replenishment pass ${pass}" >&2
    exit 1
  fi

  task_id="${task_arn##*/}"
  echo "Task: ${task_arn}"
  aws ecs wait tasks-stopped \
    --cluster "${CLUSTER}" \
    --tasks "${task_arn}" \
    --region "${REGION}"

  result="$(aws ecs describe-tasks \
    --cluster "${CLUSTER}" \
    --tasks "${task_arn}" \
    --region "${REGION}" \
    --output json)"
  exit_code="$(echo "${result}" | jq -r '.tasks[0].containers[] | select(.name == "backend-api") | .exitCode')"
  reason="$(echo "${result}" | jq -r '.tasks[0].stoppedReason // ""')"
  log_stream="ecs/backend-api/${task_id}"

  echo "== Replenishment pass ${pass} output =="
  aws logs get-log-events \
    --log-group-name "${LOG_GROUP}" \
    --log-stream-name "${log_stream}" \
    --start-from-head \
    --region "${REGION}" \
    --query 'events[].message' \
    --output text || true

  if [[ "${exit_code}" != "0" ]]; then
    echo "ERROR: pass ${pass} failed (exit=${exit_code}, reason=${reason})" >&2
    exit 1
  fi
  echo "LOG_STREAM_${pass}=${LOG_GROUP}:${log_stream}"
}

# A reorder-policy PO can already occupy the one-pending-PO-per-ingredient slot.
# Pass 1 safely receives it. Pass 2 then creates this run's deterministic DEMO
# PO, or returns the already-created row without another receipt on a retry.
run_pass 1
run_pass 2

echo "PASS: PO and receipt workflow completed"
echo "DEMO_RUN_ID=${DEMO_RUN_ID}"
echo "Next: ./scripts/demo-orders.sh ${DEMO_RUN_ID}"
