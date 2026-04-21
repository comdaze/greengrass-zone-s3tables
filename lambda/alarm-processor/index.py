"""
alarm-processor Lambda — 场站告警处理
由 IoT Rule 触发，监听 windpower/site/+/*/telemetry
检测异常指标 → SNS 通知 → 写入告警记录
"""
import json
import boto3
from datetime import datetime

sns = boto3.client("sns")
ALARM_TOPIC_ARN = "arn:aws-cn:sns:cn-north-1:<ACCOUNT_ID>:windpower-alarms"

ALARM_RULES = {
    "bearing_temperature":  {"threshold": 80,  "level": "P1", "msg": "轴承温度过高"},
    "nacelle_temperature":  {"threshold": 65,  "level": "P2", "msg": "机舱温度偏高"},
    "cell_max_temperature": {"threshold": 45,  "level": "P1", "msg": "电池温度过高"},
    "soc":                  {"threshold_low": 5, "level": "P1", "msg": "SOC 过低"},
    "gearbox_oil_temperature": {"threshold": 70, "level": "P1", "msg": "齿轮箱油温过高"},
}


def lambda_handler(event, context):
    site_id = event.get("site_id", "unknown")
    device_id = event.get("device_id", "unknown")
    measurements = event.get("measurements", {})
    if isinstance(measurements, str):
        measurements = json.loads(measurements)

    alarms = []
    for metric, rule in ALARM_RULES.items():
        value = measurements.get(metric)
        if value is None:
            continue
        if "threshold" in rule and value > rule["threshold"]:
            alarms.append({"metric": metric, "value": value,
                           "threshold": rule["threshold"],
                           "level": rule["level"], "msg": rule["msg"]})
        if "threshold_low" in rule and value < rule["threshold_low"]:
            alarms.append({"metric": metric, "value": value,
                           "threshold": rule["threshold_low"],
                           "level": rule["level"], "msg": rule["msg"]})

    for alarm in alarms:
        sns.publish(
            TopicArn=ALARM_TOPIC_ARN,
            Subject=f"[{alarm['level']}] {site_id}/{device_id} - {alarm['msg']}",
            Message=json.dumps({
                "site_id": site_id, "device_id": device_id,
                "alarm": alarm,
                "timestamp": datetime.utcnow().isoformat() + "Z"
            }, ensure_ascii=False)
        )

    return {"alarms_triggered": len(alarms)}
