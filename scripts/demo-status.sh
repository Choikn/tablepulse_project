#!/usr/bin/env bash
set -euo pipefail

REGION="ca-central-1"
CLUSTER="tablepulse-dev-application"
STREAM="tablepulse-restaurant-events"
FLINK_APP="tablepulse-realtime"
API_BASE="https://hrz0tl7gn6.execute-api.ca-central-1.amazonaws.com"
CLOUDFRONT_URL="https://d2vhgkn5awwm03.cloudfront.net/"
TABLE="tablepulse-realtime"
STORE_ID="STORE-001"
INGREDIENT_ID="ING-001"
MENU_ID="MENU-001"

for command in aws curl jq; do
  command -v "${command}" >/dev/null || {
    echo "ERROR: ${command} is required" >&2
    exit 1
  }
done

echo "== Runtime =="
aws ecs describe-services \
  --cluster "${CLUSTER}" \
  --services \
    tablepulse-dev-backend-api \
    tablepulse-dev-outbox-worker \
    tablepulse-dev-realtime-producer \
  --region "${REGION}" \
  --query 'services[].{service:serviceName,desired:desiredCount,running:runningCount,pending:pendingCount,rollout:deployments[0].rolloutState}' \
  --output table

aws kinesis describe-stream-summary \
  --stream-name "${STREAM}" \
  --region "${REGION}" \
  --query 'StreamDescriptionSummary.{stream:StreamName,status:StreamStatus,consumers:ConsumerCount}' \
  --output table

aws kinesisanalyticsv2 describe-application \
  --application-name "${FLINK_APP}" \
  --region "${REGION}" \
  --query 'ApplicationDetail.{application:ApplicationName,status:ApplicationStatus,version:ApplicationVersionId}' \
  --output table

echo "== STORE-001 DynamoDB =="
aws dynamodb get-item \
  --table-name "${TABLE}" \
  --key "{\"PK\":{\"S\":\"STORE#${STORE_ID}\"},\"SK\":{\"S\":\"INGREDIENT#${INGREDIENT_ID}\"}}" \
  --consistent-read \
  --region "${REGION}" \
  --query 'Item.{ingredient:ingredient_id.S,current_quantity:current_quantity_projection.N,last_sequence:last_applied_sequence.N,last_receipt:last_receipt_at.S,settled_sequence:settled_sequence.N,settled_quantity:settled_quantity.N,settlement_version:settlement_version.N,quantity_basis:quantity_basis.S}' \
  --output table

aws dynamodb get-item \
  --table-name "${TABLE}" \
  --key "{\"PK\":{\"S\":\"STORE#${STORE_ID}\"},\"SK\":{\"S\":\"SALES\"}}" \
  --consistent-read \
  --region "${REGION}" \
  --query 'Item.{orders:today_order_count.N,sales:today_sales_amount.N,recent_5m:recent_order_count_5m.N,updated:provisional_updated_at.S}' \
  --output table

aws dynamodb get-item \
  --table-name "${TABLE}" \
  --key "{\"PK\":{\"S\":\"STORE#${STORE_ID}\"},\"SK\":{\"S\":\"MENU#${MENU_ID}\"}}" \
  --consistent-read \
  --region "${REGION}" \
  --query 'Item.{menu:menu_id.S,quantity:today_quantity_sold.N,orders:today_order_count.N,sales:today_sales_amount.N,updated:provisional_updated_at.S}' \
  --output table

echo "== User path =="
curl -fsSI "${CLOUDFRONT_URL}" | sed -n '1p'
dashboard="$(curl -fsS "${API_BASE}/api/dashboard")"
decision="$(curl -fsS "${API_BASE}/api/decision?store_id=${STORE_ID}")"
echo "${dashboard}" | jq '{decision_status, decision_source: ._meta.decision_source, ingredients: (.ingredients | length), menus: (.menus | length), sales}'
echo "${decision}" | jq --arg ingredient "${INGREDIENT_ID}" '{decision_source, baseline_processing_run_id, ingredient: (.items[] | select(.ingredient_id == $ingredient) | {ingredient_id,current_quantity,baseline_source,forecast_method,stockout_risk,recommended_quantity})}'
