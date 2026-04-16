import json
import boto3
from datetime import datetime

iot = boto3.client("iot-data")


def lambda_handler(event, context):
    thing_name = event.get("thingName", "Zone1Core")
    statuses = event.get("statuses", [])
    report_time = event.get("reportTime")

    if not statuses:
        return {"statusCode": 200, "message": "no statuses"}

    # Read existing shadow
    try:
        existing = iot.get_thing_shadow(thingName=thing_name)
        shadow = json.loads(existing["payload"].read())
        components = shadow.get("state", {}).get("reported", {}).get("components", {})
    except Exception:
        components = {}

    # Merge new statuses
    for s in statuses:
        components[s["component"]] = {
            "version": s["version"],
            "status": s["status"],
            "error": s.get("error"),
            "deployTime": s.get("deployTime"),
            "syncSource": "real_inner_zone_report"
        }

    payload = {
        "state": {
            "reported": {
                "components": components,
                "syncMethod": "real_status_report",
                "lastReportTime": report_time,
                "syncTime": datetime.utcnow().isoformat() + "Z"
            }
        }
    }

    iot.update_thing_shadow(
        thingName=thing_name,
        payload=json.dumps(payload)
    )

    return {"statusCode": 200, "updated": len(statuses)}
