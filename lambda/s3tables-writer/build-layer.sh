#!/bin/bash
# Build Lambda Layer with pyiceberg + pyarrow for Amazon Linux 2023 (Python 3.12)
set -e

LAYER_DIR="$(cd "$(dirname "$0")" && pwd)"
OUTPUT="$LAYER_DIR/layer-pyiceberg.zip"

echo "Building Lambda Layer with pyiceberg..."

docker run --rm -v "$LAYER_DIR:/out" \
  public.ecr.aws/lambda/python:3.12 \
  bash -c "
    pip install pyiceberg[s3tables,pyarrow] -t /tmp/python --no-cache-dir &&
    cd /tmp &&
    zip -r9 /out/layer-pyiceberg.zip python -x '*.pyc' 'python/pyiceberg/avro/*' 'python/*dist-info/*'
  "

echo "Layer built: $OUTPUT ($(du -h "$OUTPUT" | cut -f1))"
