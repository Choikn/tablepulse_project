#!/usr/bin/env bash
set -euo pipefail

REGION="ca-central-1"
CLUSTER="tablepulse-dev-application"
TASK_DEFINITION="tablepulse-dev-realtime-producer"
CONTAINER="realtime-producer"
SUBNETS="subnet-0d5d39722234544e0,subnet-045980449747c1504"
SECURITY_GROUP="sg-0d3a84169c8f9e559"
BACKEND_LOG_GROUP="/ecs/tablepulse-dev/backend-api"
PRODUCER_LOG_GROUP="/ecs/tablepulse-dev/realtime-producer"
API_BASE="https://hrz0tl7gn6.execute-api.ca-central-1.amazonaws.com"
DEMO_RUN_ID="${1:-demo-orders-$(date -u +%Y%m%dT%H%M%SZ)}"
TIMEOUT_SECONDS="${DEMO_ORDER_TIMEOUT_SECONDS:-180}"
TASK_ARN=""

for command in aws curl jq grep; do
  command -v "${command}" >/dev/null || {
    echo "ERROR: ${command} is required" >&2
    exit 1
  }
done

cleanup() {
  if [[ -n "${TASK_ARN}" ]]; then
    status="$(aws ecs describe-tasks \
      --cluster "${CLUSTER}" --tasks "${TASK_ARN}" --region "${REGION}" \
      --query 'tasks[0].lastStatus' --output text 2>/dev/null || true)"
    if [[ "${status}" == "RUNNING" || "${status}" == "PENDING" ]]; then
      aws ecs stop-task \
        --cluster "${CLUSTER}" \
        --task "${TASK_ARN}" \
        --reason "Bounded TABLEPULSE demo order completed" \
        --region "${REGION}" >/dev/null
      aws ecs wait tasks-stopped \
        --cluster "${CLUSTER}" --tasks "${TASK_ARN}" --region "${REGION}" || true
    fi
  fi
}
trap cleanup EXIT INT TERM

baseline="$(curl -fsS "${API_BASE}/api/dashboard")"
before_orders="$(echo "${baseline}" | jq -r '.sales.today_order_count')"
start_seconds="$(date -u +%s)"
start_millis="${start_seconds}000"

override="$(jq -cn \
  --arg container "${CONTAINER}" \
  --arg run_id "${DEMO_RUN_ID}" \
  '{containerOverrides:[{name:$container,environment:[
    {name:"START_AT",value:"2026-09-08T12:00:00+09:00"},
    {name:"TIME_SCALE",value:"120"},
    {name:"RUN_ID",value:$run_id},
    {name:"REQUEST_TIMEOUT",value:"10"}
  ]}]}')"

echo "Starting bounded customer-order run ${DEMO_RUN_ID}"
TASK_ARN="$(aws ecs run-task \
  --cluster "${CLUSTER}" \
  --task-definition "${TASK_DEFINITION}" \
  --launch-type FARGATE \
  --network-configuration "awsvpcConfiguration={subnets=[${SUBNETS}],securityGroups=[${SECURITY_GROUP}],assignPublicIp=ENABLED}" \
  --overrides "${override}" \
  --region "${REGION}" \
  --query 'tasks[0].taskArn' \
  --output text)"

if [[ -z "${TASK_ARN}" || "${TASK_ARN}" == "None" ]]; then
  echo "ERROR: ECS did not start the producer task" >&2
  exit 1
fi

task_id="${TASK_ARN##*/}"
producer_stream="ecs/realtime-producer/${task_id}"
echo "Task: ${TASK_ARN}"
echo "Producer log: ${PRODUCER_LOG_GROUP}:${producer_stream}"

aws ecs wait tasks-running \
  --cluster "${CLUSTER}" \
  --tasks "${TASK_ARN}" \
  --region "${REGION}"

deadline=$((start_seconds + TIMEOUT_SECONDS))
order_log=""
while (( $(date -u +%s) < deadline )); do
  messages="$(aws logs filter-log-events \
    --log-group-name "${BACKEND_LOG_GROUP}" \
    --start-time "${start_millis}" \
    --region "${REGION}" \
    --output json 2>/dev/null || true)"
  order_log="$(echo "${messages}" | jq -r \
    '.events[].message | select(contains("POST /stores/STORE-001/orders")) | select(contains(" 201 "))' \
    | tail -n 1 || true)"
  if [[ -n "${order_log}" ]]; then
    break
  fi
  sleep 5
done

if [[ -z "${order_log}" ]]; then
  echo "ERROR: no STORE-001 order HTTP 201 was observed within ${TIMEOUT_SECONDS}s" >&2
  exit 1
fi

echo "ORDER_201=${order_log}"
cleanup
TASK_ARN=""

after_orders="${before_orders}"
for _ in {1..36}; do
  dashboard="$(curl -fsS "${API_BASE}/api/dashboard")"
  after_orders="$(echo "${dashboard}" | jq -r '.sales.today_order_count')"
  if (( after_orders > before_orders )); then
    break
  fi
  sleep 5
done

if (( after_orders <= before_orders )); then
  echo "ERROR: order reached Backend but DynamoDB dashboard projection did not advance" >&2
  exit 1
fi

echo "PASS: Backend order and downstream dashboard projection advanced"
echo "TODAY_ORDER_COUNT=${before_orders}->${after_orders}"
echo "DEMO_RUN_ID=${DEMO_RUN_ID}"
echo "The one-off producer task is stopped; Terraform producer desired count remains 0."
