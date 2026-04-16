import json
import boto3
from datetime import datetime

OUTER_CORE_THING = "Zone3ProxyDevice"
INNER_CORE_THING = "Zone1Core"
SKIP_PREFIXES = ("aws.greengrass", "com.example.Zone3TransferAgent", "com.example.Zone1DeployAgent")

gg = boto3.client("greengrassv2")
iot = boto3.client("iot-data")


def lambda_handler(event, context):
    response = gg.list_installed_components(coreDeviceThingName=OUTER_CORE_THING)

    components = {}
    for c in response.get("installedComponents", []):
        name = c["componentName"]
        if any(name.startswith(p) for p in SKIP_PREFIXES):
            continue
        components[name] = {
            "version": c["componentVersion"],
            "status": c.get("lifecycleState", "UNKNOWN"),
            "syncSource": "mirrored_from_zone3"
        }

    payload = {
        "state": {
            "reported": {
                "components": components,
                "syncMethod": "cloud_mirror",
                "syncTime": datetime.utcnow().isoformat() + "Z"
            }
        }
    }

    iot.update_thing_shadow(
        thingName=INNER_CORE_THING,
        payload=json.dumps(payload)
    )

    return {"statusCode": 200, "synced": len(components), "components": components}
