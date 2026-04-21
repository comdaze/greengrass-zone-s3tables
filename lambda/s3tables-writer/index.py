"""
S3 Tables Writer Lambda — IoT Rule → Lambda → S3 Tables (Iceberg)

Receives telemetry from IoT Rule, determines target table by device_type,
and appends data to S3 Tables via PyIceberg REST catalog.
"""
import json
import os
import logging
from datetime import datetime, timezone

import pyarrow as pa
from pyiceberg.catalog import load_catalog

logger = logging.getLogger()
logger.setLevel(logging.INFO)

# ─── Configuration ───
REGION = os.environ.get("AWS_REGION", "cn-north-1")
TABLE_BUCKET_ARN = os.environ.get(
    "TABLE_BUCKET_ARN",
    "arn:aws-cn:s3tables:cn-north-1:<ACCOUNT_ID>:bucket/windpower-data",
)
NAMESPACE = os.environ.get("NAMESPACE", "telemetry")

# device_type → Iceberg table name
TABLE_MAP = {
    "wind_turbine": "turbine_telemetry",
    "energy_storage": "ess_telemetry",
    "grid_meter": "grid_telemetry",
}

# ─── Iceberg catalog (singleton, reused across invocations) ───
_catalog = None


def get_catalog():
    global _catalog
    if _catalog is None:
        _catalog = load_catalog(
            "s3tables",
            **{
                "type": "rest",
                "uri": f"https://s3tables.{REGION}.amazonaws.com.cn/iceberg",
                "warehouse": TABLE_BUCKET_ARN,
                "rest.sigv4-enabled": "true",
                "rest.signing-name": "s3tables",
                "rest.signing-region": REGION,
            },
        )
    return _catalog


# ─── All possible fields for telemetry records ───
ALL_FIELDS = {
    "site_id": "",
    "device_id": "",
    "device_type": "",
    "timestamp": None,  # filled dynamically
    "location": "{}",
    "measurements": "{}",
    "status": "",
    "alarm_code": "",
}

# Cache loaded table schemas: table_name → pa.Schema
_table_schemas: dict[str, pa.Schema] = {}


def _ensure_json_str(value, default="{}"):
    """Ensure value is a JSON string. If it's a dict/list, serialize it."""
    if value is None:
        return default
    if isinstance(value, str):
        return value
    return json.dumps(value)


def build_record(event: dict) -> dict:
    """Normalize an IoT message into a flat record for the Iceberg table."""
    return {
        "site_id": event.get("site_id", ""),
        "device_id": event.get("device_id", ""),
        "device_type": event.get("device_type", ""),
        "timestamp": event.get("timestamp", datetime.now(timezone.utc).isoformat()),
        "location": _ensure_json_str(event.get("location")),
        "measurements": _ensure_json_str(event.get("measurements")),
        "status": event.get("status", ""),
        "alarm_code": event.get("alarm_code") or "",
    }


def handler(event, context):
    """
    Entry point. Accepts a single IoT message or a list of messages.
    IoT Rule SQL can forward the full message as-is.
    """
    logger.info("Received event: %s", json.dumps(event)[:500])

    # Support both single message and batch
    messages = event if isinstance(event, list) else [event]

    # Group by target table
    table_records: dict[str, list[dict]] = {}
    for msg in messages:
        device_type = msg.get("device_type", "")
        table_name = TABLE_MAP.get(device_type)
        if not table_name:
            logger.warning("Unknown device_type: %s, skipping", device_type)
            continue
        table_records.setdefault(table_name, []).append(build_record(msg))

    if not table_records:
        logger.warning("No valid records to write")
        return {"statusCode": 200, "body": "no records"}

    catalog = get_catalog()
    results = {}

    for table_name, records in table_records.items():
        try:
            iceberg_table = catalog.load_table(f"{NAMESPACE}.{table_name}")

            # Get Arrow schema from Iceberg table (cached)
            if table_name not in _table_schemas:
                _table_schemas[table_name] = iceberg_table.schema().as_arrow()
            arrow_schema = _table_schemas[table_name]
            col_names = [f.name for f in arrow_schema]

            # Build Arrow table using only columns present in the Iceberg table
            arrays = {
                field.name: pa.array(
                    [r.get(field.name, "") for r in records], type=field.type
                )
                for field in arrow_schema
            }
            arrow_table = pa.table(arrays, schema=arrow_schema)

            # Append to Iceberg table
            iceberg_table.append(arrow_table)

            results[table_name] = len(records)
            logger.info("Appended %d records to %s (cols: %s)", len(records), table_name, col_names)

        except Exception:
            logger.exception("Failed to write to %s", table_name)
            raise

    return {"statusCode": 200, "body": json.dumps(results)}
