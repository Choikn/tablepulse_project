#!/usr/bin/env bash
# Build the Managed Service for Apache Flink application bundle.
#
#   flink/build/app.zip
#     main.py
#     tablepulse_realtime/**          (this package, flattened to import root)
#     restaurant_contract/**          (vendored path dependency)
#     boto3/**, botocore/** ...        (vendored -- MSF's Python env is minimal)
#     lib/flink-sql-connector-*.jar   (Kinesis connector for the DataStream API)
#
# apache-flink itself is NOT bundled: the MSF runtime provides PyFlink.
#
# Upload + register the bundle with:
#   aws s3 cp flink/build/app.zip \
#     "s3://$(cd ../infra/stacks/realtime && terraform output -raw lake_bucket_name)/system/flink/artifacts/app.zip"
#   aws kinesisanalyticsv2 update-application ...   (see flink/README.md)

set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BUILD="$HERE/build"
STAGING="$BUILD/staging"

# Flink 1.20 line. Bump together with the MSF runtime_environment in Terraform.
# legacy FlinkKinesisConsumer(= sources.py가 쓰는 것)가 든 fat jar.
KINESIS_CONNECTOR_VERSION="${KINESIS_CONNECTOR_VERSION:-5.0.0-1.20}"
KINESIS_CONNECTOR_JAR="flink-sql-connector-kinesis-${KINESIS_CONNECTOR_VERSION}.jar"
KINESIS_CONNECTOR_URL="${KINESIS_CONNECTOR_URL:-https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kinesis/${KINESIS_CONNECTOR_VERSION}/${KINESIS_CONNECTOR_JAR}}"

rm -rf "$BUILD"
mkdir -p "$STAGING/lib"

cp "$HERE/main.py" "$STAGING/main.py"
cp -r "$HERE/src/tablepulse_realtime" "$STAGING/tablepulse_realtime"

# Vendor runtime deps (path dependency + boto3), excluding apache-flink.
uv pip install \
  --target "$STAGING" \
  --no-compile-bytecode \
  boto3 \
  tzdata \
  "$HERE/../contracts/restaurant-contract"

# Drop the vendored dist-info/pyc noise to keep the bundle small.
find "$STAGING" -name '__pycache__' -type d -prune -exec rm -rf {} +
find "$STAGING" -name '*.dist-info' -type d -prune -exec rm -rf {} +

if [[ ! -f "$BUILD/$KINESIS_CONNECTOR_JAR" ]]; then
  curl -fsSL "$KINESIS_CONNECTOR_URL" -o "$STAGING/lib/$KINESIS_CONNECTOR_JAR"
else
  cp "$BUILD/$KINESIS_CONNECTOR_JAR" "$STAGING/lib/$KINESIS_CONNECTOR_JAR"
fi

( cd "$STAGING" && zip -qr "$BUILD/app.zip" . )
echo "built $BUILD/app.zip ($(du -h "$BUILD/app.zip" | cut -f1))"
