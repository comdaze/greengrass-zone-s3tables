import time, os, subprocess, glob, shutil, json

ARTIFACTS_DIR = '/greengrass/v2/packages/artifacts'
ZONE1_IP = '<ZONE1_PRIVATE_IP>'
SSH_KEY = '/home/ec2-user/.ssh/zone3_to_zone1'
MARKER_DIR = '/tmp/transfer-markers'
STAGE_DIR = '/tmp/transfer-stage'
MQTT_TOPIC = 'greengrass/inner-zone/deploy-status'
LOG = '[Zone3TransferAgent v1.2.0]'

os.makedirs(MARKER_DIR, exist_ok=True)
os.makedirs(STAGE_DIR, exist_ok=True)
print(f'{LOG} Started - watching {ARTIFACTS_DIR}', flush=True)

# --- MQTT publish via Greengrass IPC ---
ipc_client = None

def get_ipc():
    global ipc_client
    if ipc_client is None:
        try:
            from awsiot.greengrasscoreipc import connect
            ipc_client = connect()
            print(f'{LOG} IPC connected', flush=True)
        except Exception as e:
            print(f'{LOG} IPC connect failed: {e}', flush=True)
    return ipc_client

def mqtt_publish(payload_dict):
    try:
        from awsiot.greengrasscoreipc.model import PublishToIoTCoreRequest, QOS
        client = get_ipc()
        if not client:
            return False
        req = PublishToIoTCoreRequest(
            topic_name=MQTT_TOPIC,
            qos=QOS.AT_LEAST_ONCE,
            payload=json.dumps(payload_dict).encode()
        )
        client.new_publish_to_iot_core().activate(req).result(timeout=5)
        print(f'{LOG} MQTT published to {MQTT_TOPIC}', flush=True)
        return True
    except Exception as e:
        print(f'{LOG} MQTT publish failed: {e}', flush=True)
        return False

# --- SSH helpers ---
def ssh_exec(cmd_str):
    cmd = ['sudo', '-u', 'ec2-user', 'ssh', '-i', SSH_KEY,
           '-o', 'StrictHostKeyChecking=no', '-o', 'ConnectTimeout=5',
           f'ec2-user@{ZONE1_IP}', cmd_str]
    r = subprocess.run(cmd, capture_output=True, text=True, timeout=15)
    return r.stdout.strip() if r.returncode == 0 else None

def transfer(src, dst_name):
    staged = f'{STAGE_DIR}/{dst_name}'
    shutil.copy2(src, staged)
    os.chmod(staged, 0o644)
    cmd = ['sudo', '-u', 'ec2-user', 'scp', '-i', SSH_KEY, '-o', 'StrictHostKeyChecking=no',
           staged, f'ec2-user@{ZONE1_IP}:/tmp/incoming/{dst_name}']
    r = subprocess.run(cmd, capture_output=True)
    os.remove(staged)
    if r.returncode == 0:
        print(f'{LOG} Transferred: {dst_name}', flush=True)
        return True
    print(f'{LOG} Failed: {dst_name} - {r.stderr.decode().strip()}', flush=True)
    return False

def transfer_text(content, dst_name):
    staged = f'{STAGE_DIR}/{dst_name}'
    with open(staged, 'w') as f:
        f.write(content)
    os.chmod(staged, 0o644)
    cmd = ['sudo', '-u', 'ec2-user', 'scp', '-i', SSH_KEY, '-o', 'StrictHostKeyChecking=no',
           staged, f'ec2-user@{ZONE1_IP}:/tmp/incoming/{dst_name}']
    r = subprocess.run(cmd, capture_output=True)
    os.remove(staged)
    if r.returncode == 0:
        print(f'{LOG} Transferred: {dst_name}', flush=True)
        return True
    print(f'{LOG} Failed: {dst_name} - {r.stderr.decode().strip()}', flush=True)
    return False

def gen_local_recipe(comp_name, ver, py_filename):
    return f"""---
RecipeFormatVersion: '2020-01-25'
ComponentName: {comp_name}
ComponentVersion: '{ver}'
Manifests:
  - Platform:
      os: linux
    Lifecycle:
      Setenv:
        GG_ZONE: "edge"
      Run: python3 -u {{artifacts:path}}/{py_filename}
"""

# --- Status sync: read Zone1 deploy status and publish to cloud ---
def sync_inner_zone_status():
    raw = ssh_exec('cat /tmp/deploy-status/*.json 2>/dev/null')
    if not raw:
        return
    statuses = []
    for line in raw.replace('}{', '}\n{').split('\n'):
        line = line.strip()
        if not line:
            continue
        try:
            statuses.append(json.loads(line))
        except json.JSONDecodeError:
            continue
    if statuses:
        payload = {
            "thingName": "Zone1Core",
            "statuses": statuses,
            "reportTime": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        }
        if mqtt_publish(payload):
            ssh_exec('sudo rm -f /tmp/deploy-status/*.json')
            print(f'{LOG} Synced {len(statuses)} status(es) from Zone1', flush=True)

# --- Main loop ---
while True:
    try:
        # Forward: transfer new components to Zone1
        for comp_dir in glob.glob(f'{ARTIFACTS_DIR}/com.example.*/'):
            comp_name = os.path.basename(comp_dir.rstrip('/'))
            if 'TransferAgent' in comp_name or 'DeployAgent' in comp_name:
                continue
            short = comp_name.split('.')[-1].lower()
            for ver_dir in glob.glob(f'{comp_dir}*/'):
                ver = os.path.basename(ver_dir.rstrip('/'))
                marker = f'{MARKER_DIR}/{comp_name}-{ver}'
                if os.path.exists(marker):
                    continue
                py_files = glob.glob(f'{ver_dir}*.py')
                if not py_files:
                    continue
                print(f'{LOG} Detected: {comp_name} v{ver}', flush=True)
                py_name = os.path.basename(py_files[0])
                ok = transfer(py_files[0], py_name)
                if ok:
                    recipe = gen_local_recipe(comp_name, ver, py_name)
                    original_short = comp_name.split('.')[-1]
                    recipe_name = f'{original_short}-recipe-{ver}.yaml'
                    ok = transfer_text(recipe, recipe_name)
                if ok:
                    open(marker, 'w').close()
                    print(f'{LOG} SUCCESS: {comp_name} v{ver}', flush=True)

        # Reverse: sync Zone1 deploy status to cloud
        sync_inner_zone_status()

        time.sleep(5)
    except Exception as e:
        print(f'{LOG} Error: {e}', flush=True)
        time.sleep(5)
