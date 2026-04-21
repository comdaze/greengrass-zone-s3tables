import time, os, subprocess, glob, re, shutil, json

INCOMING_DIR = '/tmp/incoming'
ARTIFACT_STAGE = '/tmp/gg-artifacts'
STATUS_DIR = '/tmp/deploy-status'
LOG = '[Zone1DeployAgent v1.5.0]'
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
    """从 recipe YAML 中读取 ComponentName, ComponentVersion, py 文件名"""
    try:
        with open(recipe_path) as f:
            content = f.read()
        name_m = re.search(r'ComponentName:\s*["\']?([^\s"\']+)', content)
        ver_m = re.search(r'ComponentVersion:\s*["\']?([^\s"\']+)', content)
        py_m = re.search(r'Run:.*?/([^\s/]+\.py)', content)
        name = name_m.group(1) if name_m else None
        ver = str(ver_m.group(1)) if ver_m else None
        py_file = py_m.group(1) if py_m else None
        return name, ver, py_file
    except Exception:
        return None, None, None

while True:
    try:
        # 收集所有待部署的 recipe
        pending = []
        for recipe_path in glob.glob(f'{INCOMING_DIR}/*-recipe-*.yaml'):
            if os.path.exists(f'{recipe_path}.deployed'):
                continue
            comp_name, comp_ver, py_file = parse_recipe(recipe_path)
            if not comp_name or not comp_ver or not py_file:
                continue
            py_path = f'{INCOMING_DIR}/{py_file}'
            if not os.path.exists(py_path):
                continue
            pending.append((recipe_path, comp_name, comp_ver, py_file, py_path))

        if pending:
            # 准备 artifact 目录
            for recipe_path, comp_name, comp_ver, py_file, py_path in pending:
                art_dir = f'{ARTIFACT_STAGE}/{comp_name}/{comp_ver}'
                os.makedirs(art_dir, exist_ok=True)
                shutil.copy2(py_path, art_dir)

            # 批量部署：单条 --merge 命令包含所有组件
            merge_args = []
            for _, comp_name, comp_ver, _, _ in pending:
                merge_args.extend(['--merge', f'{comp_name}={comp_ver}'])

            names = ', '.join(f'{c[1]} v{c[2]}' for c in pending)
            print(f'{LOG} Batch deploying: {names}', flush=True)

            r = subprocess.run(
                ['sudo', CLI, 'deployment', 'create'] + merge_args +
                ['--recipeDir', INCOMING_DIR,
                 '--artifactDir', ARTIFACT_STAGE],
                capture_output=True, text=True, timeout=60
            )

            if r.returncode == 0:
                print(f'{LOG} Batch SUCCESS: {names}', flush=True)
                for recipe_path, comp_name, comp_ver, _, _ in pending:
                    open(f'{recipe_path}.deployed', 'w').close()
                    write_status(comp_name, comp_ver, success=True)
            else:
                print(f'{LOG} Batch FAILED: {r.stderr[:300]}', flush=True)
                for _, comp_name, comp_ver, _, _ in pending:
                    write_status(comp_name, comp_ver, success=False, error=r.stderr)

        time.sleep(5)
    except Exception as e:
        print(f'{LOG} Error: {e}', flush=True)
        time.sleep(5)
