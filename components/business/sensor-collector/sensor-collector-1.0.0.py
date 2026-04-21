#!/usr/bin/env python3
"""
SensorCollector v1.0.0 — 一区传感器数据采集组件
运行在 Zone1 离线 Greengrass Core 上
采集风机 PLC (Modbus)、储能 BMS (IEC104)、电网数据
缓存到本地 SQLite，定时输出到 /tmp/data-outbox/ 供三区读取
"""
import json
import os
import time
import sqlite3
import struct
import socket
from datetime import datetime, timezone

# ─── 配置 ───
SITE_ID = os.environ.get("SITE_ID", "SITE-HB-001")
OUTBOX_DIR = "/tmp/data-outbox"
DB_PATH = "/tmp/sensor-data/telemetry.db"
COLLECT_INTERVAL = 5       # 采集间隔（秒）
FLUSH_INTERVAL = 30        # 输出间隔（秒）
MAX_BATCH_SIZE = 100       # 每批最大记录数

LOG = "[SensorCollector v1.0.0]"

# ─── Modbus TCP 设备配置 ───
TURBINE_DEVICES = [
    {"device_id": "WT-001", "ip": "192.168.1.101", "port": 502,
     "location": {"latitude": 41.8057, "longitude": 123.4315}},
    {"device_id": "WT-002", "ip": "192.168.1.102", "port": 502,
     "location": {"latitude": 41.8062, "longitude": 123.4320}},
]

TURBINE_REGISTERS = {
    "wind_speed":           (0,  1, 0.1),
    "wind_direction":       (2,  1, 1),
    "rotor_speed":          (4,  1, 0.1),
    "active_power":         (6,  2, 0.1),
    "nacelle_temperature":  (10, 1, 0.1),
    "bearing_temperature":  (12, 1, 0.1),
    "blade_pitch_angle":    (14, 1, 0.1),
}

ESS_DEVICES = [
    {"device_id": "ESS-001", "ip": "192.168.2.101", "port": 502,
     "location": {"latitude": 41.8060, "longitude": 123.4320}},
]

ESS_REGISTERS = {
    "soc":                  (0,  1, 0.1),
    "soh":                  (2,  1, 0.1),
    "voltage":              (4,  2, 0.1),
    "current":              (8,  2, 0.1),
    "active_power":         (12, 2, 0.1),
    "cell_max_temperature": (16, 1, 0.1),
    "cell_min_temperature": (18, 1, 0.1),
}


def modbus_read_holding_registers(ip, port, start, count, unit_id=1, timeout=3):
    """Modbus TCP Function Code 03: Read Holding Registers"""
    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(timeout)
        sock.connect((ip, port))
        transaction_id = 1
        protocol_id = 0
        length = 6
        request = struct.pack(">HHHBBHH",
                              transaction_id, protocol_id, length,
                              unit_id, 0x03, start, count)
        sock.send(request)
        response = sock.recv(256)
        sock.close()
        if len(response) < 9:
            return None
        values = []
        for i in range(count):
            offset = 9 + i * 2
            if offset + 2 <= len(response):
                values.append(struct.unpack(">H", response[offset:offset+2])[0])
        return values
    except Exception as e:
        print(f"{LOG} Modbus error {ip}:{port} - {e}", flush=True)
        return None


def collect_turbine(device):
    """采集单台风机数据"""
    measurements = {}
    for name, (start, count, scale) in TURBINE_REGISTERS.items():
        values = modbus_read_holding_registers(device["ip"], device["port"], start, count)
        if values:
            if count == 1:
                measurements[name] = round(values[0] * scale, 2)
            else:
                raw = (values[0] << 16) | values[1]
                measurements[name] = round(raw * scale, 2)
    if not measurements:
        return None
    return {
        "site_id": SITE_ID,
        "device_id": device["device_id"],
        "device_type": "wind_turbine",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "location": json.dumps(device["location"]),
        "measurements": json.dumps(measurements),
        "status": "running" if measurements.get("active_power", 0) > 0 else "standby",
        "alarm_code": None
    }


def collect_ess(device):
    """采集单台储能数据"""
    measurements = {}
    for name, (start, count, scale) in ESS_REGISTERS.items():
        values = modbus_read_holding_registers(device["ip"], device["port"], start, count)
        if values:
            if count == 1:
                measurements[name] = round(values[0] * scale, 2)
            else:
                raw = (values[0] << 16) | values[1]
                measurements[name] = round(raw * scale, 2)
    if not measurements:
        return None
    power = measurements.get("active_power", 0)
    status = "charging" if power > 0 else "discharging" if power < 0 else "idle"
    return {
        "site_id": SITE_ID,
        "device_id": device["device_id"],
        "device_type": "energy_storage",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "location": json.dumps(device["location"]),
        "measurements": json.dumps(measurements),
        "status": status,
        "alarm_code": None
    }


# ─── SQLite 缓存 ───
def init_db():
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    conn = sqlite3.connect(DB_PATH)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS telemetry (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            data TEXT NOT NULL,
            created_at TEXT DEFAULT CURRENT_TIMESTAMP,
            flushed INTEGER DEFAULT 0
        )
    """)
    conn.commit()
    return conn


def buffer_record(conn, record):
    conn.execute("INSERT INTO telemetry (data) VALUES (?)",
                 (json.dumps(record, ensure_ascii=False),))
    conn.commit()


def flush_to_outbox(conn):
    """将未输出的记录写入 /tmp/data-outbox/ 供三区 SSH 读取"""
    os.makedirs(OUTBOX_DIR, exist_ok=True)
    cursor = conn.execute(
        "SELECT id, data FROM telemetry WHERE flushed = 0 ORDER BY id LIMIT ?",
        (MAX_BATCH_SIZE,))
    rows = cursor.fetchall()
    if not rows:
        return 0
    ts = datetime.now().strftime("%Y%m%d%H%M%S")
    filename = f"{OUTBOX_DIR}/batch-{ts}.jsonl"
    ids = []
    with open(filename, "w") as f:
        for row_id, data in rows:
            f.write(data + "\n")
            ids.append(row_id)
    os.chmod(filename, 0o666)
    placeholders = ",".join("?" * len(ids))
    conn.execute(f"UPDATE telemetry SET flushed = 1 WHERE id IN ({placeholders})", ids)
    conn.commit()
    conn.execute("DELETE FROM telemetry WHERE flushed = 1 AND created_at < datetime('now', '-1 hour')")
    conn.commit()
    print(f"{LOG} Flushed {len(ids)} records to {filename}", flush=True)
    return len(ids)


# ─── 主循环 ───
def main():
    print(f"{LOG} Started - site={SITE_ID}", flush=True)
    conn = init_db()
    last_flush = time.time()
    while True:
        try:
            for device in TURBINE_DEVICES:
                record = collect_turbine(device)
                if record:
                    buffer_record(conn, record)
            for device in ESS_DEVICES:
                record = collect_ess(device)
                if record:
                    buffer_record(conn, record)
            if time.time() - last_flush >= FLUSH_INTERVAL:
                flush_to_outbox(conn)
                last_flush = time.time()
            time.sleep(COLLECT_INTERVAL)
        except Exception as e:
            print(f"{LOG} Error: {e}", flush=True)
            time.sleep(COLLECT_INTERVAL)


if __name__ == "__main__":
    main()
