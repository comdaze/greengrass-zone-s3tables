import time, os, subprocess, glob, re, shutil, json

INCOMING_DIR = '/tmp/incoming'
ARTIFACT_STAGE = '/tmp/gg-artifacts'
STATUS_DIR = '/tmp/deploy-status'
LOG = '[Zone1DeployAgent v1.3.0]'
CLI = '/greengrass/v2/bin/greengrass-cli'

os.makedirs(STATUS_DIR, exist_ok=True)
print(f'{LOG} Started - watching {INCOMING_DIR}', flush=True)

def write_status(component, version, success, error=None):
    status = {
        "component": component,
        "version": version,
        "status": "SUCCESS" if success else "FAILED",
        "error": str(error)[:200] if error else None,
        "deployTime": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "timestamp": time.time()
    }
    path = f'{STATUS_DIR}/{component}-{version}.json'
    with open(path, 'w') as f:
        json.dump(status, f)
    os.chmod(path, 0o666)
    print(f'{LOG} Status written: {path}', flush=True)

def parse_recipe(recipe_path):
    """从 recipe YAML 中用正则读取 ComponentName 和 ComponentVersion"""
    try:
        with open(recipe_path) as f:
            content = f.read()
        name_m = re.search(r'ComponentName:\s*["\']?([^\s"\']+)', content)
        ver_m = re.search(r'ComponentVersion:\s*["\']?([^\s"\']+)', content)
        name = name_m.group(1) if name_m else None
        ver = ver_m.group(1) if ver_m else None
        return name, ver
    except Exception:
        return None, None

def find_recipe_for_py(py_path):
    """根据 .py 文件找到配对的 recipe YAML"""
    base = os.path.basename(py_path)
    m = re.match(r'(.+?)-(\d+\.\d+\.\d+)\.py$', base)
    if not m:
        return None
    name_part, ver = m.group(1), m.group(2)
    # TransferAgent 用 short name（去掉点号后的小写）作为 recipe 文件名前缀
    # 尝试: 原名、去横线名
    candidates = [
        f'{INCOMING_DIR}/{name_part}-recipe-{ver}.yaml',
        f'{INCOMING_DIR}/{name_part.replace("-", "")}-recipe-{ver}.yaml',
    ]
    for c in candidates:
        if os.path.exists(c):
            return c
    return None

while True:
    try:
        for py in glob.glob(f'{INCOMING_DIR}/*.py'):
            if os.path.exists(f'{py}.deployed'):
                continue
            recipe_path = find_recipe_for_py(py)
            if not recipe_path:
                continue
            comp_name, comp_ver = parse_recipe(recipe_path)
            if not comp_name or not comp_ver:
                continue
            comp_ver = str(comp_ver)

            print(f'{LOG} Deploying {comp_name} v{comp_ver}', flush=True)

            art_dir = f'{ARTIFACT_STAGE}/{comp_name}/{comp_ver}'
            os.makedirs(art_dir, exist_ok=True)
            shutil.copy2(py, art_dir)

            r = subprocess.run(
                ['sudo', CLI, 'deployment', 'create',
                 '--merge', f'{comp_name}={comp_ver}',
                 '--recipeDir', INCOMING_DIR,
                 '--artifactDir', ARTIFACT_STAGE],
                capture_output=True, text=True, timeout=30
            )
            if r.returncode == 0:
                print(f'{LOG} SUCCESS: {comp_name} v{comp_ver}', flush=True)
                open(f'{py}.deployed', 'w').close()
                write_status(comp_name, comp_ver, success=True)
            else:
                print(f'{LOG} FAILED: {r.stderr[:200]}', flush=True)
                write_status(comp_name, comp_ver, success=False, error=r.stderr)
        time.sleep(5)
    except Exception as e:
        print(f'{LOG} Error: {e}', flush=True)
        time.sleep(5)
