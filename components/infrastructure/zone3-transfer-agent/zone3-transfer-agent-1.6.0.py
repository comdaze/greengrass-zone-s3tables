import time, os, subprocess, glob, shutil, json, re

ARTIFACTS_DIR = '/greengrass/v2/packages/artifacts'
RECIPES_DIR = '/greengrass/v2/packages/recipes'
ZONE1_IP = '<ZONE1_PRIVATE_IP>'
SSH_KEY = '/home/ec2-user/.ssh/zone3_to_zone1'
MARKER_DIR = '/tmp/transfer-markers'
STAGE_DIR = '/tmp/transfer-stage'
SHADOW_TOPIC = '$aws/things/Zone1Core/shadow/update'
LOG = '[Zone3TransferAgent v1.6.0]'
INVENTORY_INTERVAL = 12  # every 12 loops (60s) do a full inventory sync

# Gateway-only components that should NEVER be transferred to Zone1
# DataCollectorAgent: gateway, SSH reads Zone1 data → MQTT publish
# S3UploaderAgent: gateway, SSH reads Zone1 outbox → S3 upload
# ControlAgent: gateway, subscribes IoT Core MQTT → SSH forwards to Zone1
# Zone3TransferAgent: Zone3 only, manages the transfer itself
INFRA_SKIP = {'TransferAgent', 'DataCollectorAgent', 'S3UploaderAgent', 'ControlAgent'}

os.makedirs(MARKER_DIR, exist_ok=True)
os.makedirs(STAGE_DIR, exist_ok=True)
print(f'{LOG} Started - watching {ARTIFACTS_DIR}', flush=True)

# --- Zone check: read recipe to determine if component is gateway-only ---
def is_gateway_component(comp_name):
    """Check if component should stay on gateway (Zone3) only.
    Two-layer filter:
    1. Known infrastructure component names → skip
    2. Recipe ggZone="gateway" → skip
    """
    # Layer 1: known infrastructure names
    short = comp_name.split('.')[-1]
    for skip in INFRA_SKIP:
        if skip in short:
            return True

    # Layer 2: read recipe from Greengrass store, check ggZone
    try:
        for f in os.listdir(RECIPES_DIR):
            if not f.endswith('.recipe.yaml'):
                continue
            path = os.path.join(RECIPES_DIR, f)
            with open(path) as fh:
                content = fh.read()
            if f'ComponentName: "{comp_name}"' not in content and \
               f"ComponentName: '{comp_name}'" not in content and \
               f'ComponentName: {comp_name}' not in content:
                continue
            m = re.search(r'ggZone:\s*["\']?(gateway)["\']?', content)
            if m:
                print(f'{LOG} {comp_name}: ggZone=gateway, skipping', flush=True)
                return True
            return False
    except Exception as e:
        print(f'{LOG} Recipe check error for {comp_name}: {e}', flush=True)

    return False

# --- Shadow update via Greengrass IPC (direct write to Thing Shadow) ---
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

def shadow_update(reported_dict):
    """Publish directly to Zone1Core Thing Shadow update topic."""
    try:
        from awsiot.greengrasscoreipc.model import PublishToIoTCoreRequest, QOS
        client = get_ipc()
        if not client:
            return False
        payload = {"state": {"reported": reported_dict}}
        req = PublishToIoTCoreRequest(
            topic_name=SHADOW_TOPIC,
            qos=QOS.AT_LEAST_ONCE,
            payload=json.dumps(payload).encode()
        )
        client.new_publish_to_iot_core().activate(req).result(timeout=5)
        print(f'{LOG} Shadow updated via {SHADOW_TOPIC}', flush=True)
        return True
    except Exception as e:
        print(f'{LOG} Shadow update failed: {e}', flush=True)
        global ipc_client
        ipc_client = None
        return False

# --- SSH helpers ---
def ssh_exec(cmd_str, timeout=15):
    cmd = ['sudo', '-u', 'ec2-user', 'ssh', '-i', SSH_KEY,
           '-o', 'StrictHostKeyChecking=no', '-o', 'ConnectTimeout=5',
           f'ec2-user@{ZONE1_IP}', cmd_str]
    r = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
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

# --- Full inventory: query Zone1, diff with last, update Shadow ---
_last_inventory = {}  # local cache for diffing removed components

def get_zone1_inventory():
    """SSH to Zone1, run greengrass-cli component list, parse into dict."""
    raw = ssh_exec('sudo /greengrass/v2/bin/greengrass-cli component list 2>/dev/null', timeout=20)
    if not raw:
        return None
    components = {}
    current_name = None
    current_version = None
    current_state = None
    for line in raw.split('\n'):
        line = line.strip()
        m_name = re.match(r'Component Name:\s*(.+)', line)
        m_ver = re.match(r'Version:\s*(.+)', line)
        m_state = re.match(r'State:\s*(.+)', line)
        if m_name:
            if current_name and current_name.startswith('com.example.'):
                components[current_name] = {
                    'version': current_version or '',
                    'state': current_state or 'UNKNOWN',
                }
            current_name = m_name.group(1).strip()
            current_version = None
            current_state = None
        elif m_ver:
            current_version = m_ver.group(1).strip()
        elif m_state:
            current_state = m_state.group(1).strip()
    if current_name and current_name.startswith('com.example.'):
        components[current_name] = {
            'version': current_version or '',
            'state': current_state or 'UNKNOWN',
        }
    return components if components else None

def sync_full_inventory():
    """Query Zone1 component list, diff with last inventory, update Shadow directly."""
    global _last_inventory
    inventory = get_zone1_inventory()
    if not inventory:
        return

    now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    components = {}
    for name, info in inventory.items():
        components[name] = {
            "version": info["version"],
            "state": info["state"],
            "syncSource": "real_inner_zone_report",
            "reportTime": now,
        }

    # Diff: set removed components to null
    for old_name in _last_inventory:
        if old_name not in inventory:
            components[old_name] = None
            print(f'{LOG} Component removed: {old_name}', flush=True)

    _last_inventory = dict(inventory)

    reported = {
        "components": components,
        "syncMethod": "full_inventory",
        "lastReportTime": now,
        "syncTime": now,
    }
    if shadow_update(reported):
        print(f'{LOG} Full inventory synced: {list(inventory.keys())}', flush=True)

# --- Deploy status sync: read Zone1 deploy-status files, update Shadow ---
def sync_deploy_status():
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
    if not statuses:
        return

    now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    components = {}
    for s in statuses:
        components[s["component"]] = {
            "version": s["version"],
            "status": s["status"],
            "error": s.get("error"),
            "deployTime": s.get("deployTime"),
            "syncSource": "real_inner_zone_report",
        }

    reported = {
        "components": components,
        "syncMethod": "real_status_report",
        "lastReportTime": now,
        "syncTime": now,
    }
    if shadow_update(reported):
        ssh_exec('sudo rm -f /tmp/deploy-status/*.json')
        print(f'{LOG} Synced {len(statuses)} deploy status(es) from Zone1', flush=True)

# --- Main loop ---
loop_count = 0
while True:
    try:
        # Forward: transfer new components to Zone1 (edge only)
        for comp_dir in glob.glob(f'{ARTIFACTS_DIR}/com.example.*/'):
            comp_name = os.path.basename(comp_dir.rstrip('/'))
            if is_gateway_component(comp_name):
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
                print(f'{LOG} Detected edge component: {comp_name} v{ver}', flush=True)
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

        # Reverse: sync deploy event statuses
        sync_deploy_status()

        # Reverse: periodic full inventory sync
        loop_count += 1
        if loop_count % INVENTORY_INTERVAL == 0:
            sync_full_inventory()

        time.sleep(5)
    except Exception as e:
        print(f'{LOG} Error: {e}', flush=True)
        time.sleep(5)
