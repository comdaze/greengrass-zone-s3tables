import time, os, subprocess, glob, re, shutil

INCOMING_DIR = '/tmp/incoming'
ARTIFACT_STAGE = '/tmp/gg-artifacts'
LOG = '[Zone1DeployAgent v1.1.0]'
CLI = '/greengrass/v2/bin/greengrass-cli'

print(f'{LOG} Started - watching {INCOMING_DIR}', flush=True)

def parse(f):
    m = re.match(r'(component\d+)-(\d+\.\d+\.\d+)\.py', os.path.basename(f))
    return (m.group(1), m.group(2)) if m else (None, None)

def capitalize(name):
    return name[0].upper() + name[1:]

while True:
    try:
        for py in glob.glob(f'{INCOMING_DIR}/component*.py'):
            if os.path.exists(f'{py}.deployed'):
                continue
            name, ver = parse(py)
            if not name or not ver:
                continue
            recipe = f'{INCOMING_DIR}/{name}-recipe-{ver}.yaml'
            if not os.path.exists(recipe):
                continue

            full_name = f'com.example.{capitalize(name)}'
            print(f'{LOG} Deploying {full_name} v{ver}', flush=True)

            # 构建greengrass-cli要求的artifact目录结构: {artifactDir}/{componentName}/{version}/
            art_dir = f'{ARTIFACT_STAGE}/{full_name}/{ver}'
            os.makedirs(art_dir, exist_ok=True)
            shutil.copy2(py, art_dir)

            r = subprocess.run(
                ['sudo', CLI, 'deployment', 'create',
                 '--merge', f'{full_name}={ver}',
                 '--recipeDir', INCOMING_DIR,
                 '--artifactDir', ARTIFACT_STAGE],
                capture_output=True, text=True, timeout=30
            )
            if r.returncode == 0:
                print(f'{LOG} SUCCESS: {full_name} v{ver}', flush=True)
                open(f'{py}.deployed', 'w').close()
            else:
                print(f'{LOG} FAILED: {r.stderr[:200]}', flush=True)
        time.sleep(5)
    except Exception as e:
        print(f'{LOG} Error: {e}', flush=True)
        time.sleep(5)
