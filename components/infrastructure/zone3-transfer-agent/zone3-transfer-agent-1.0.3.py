import time
import os
import subprocess
import glob
import shutil

ARTIFACTS_DIR = '/greengrass/v2/packages/artifacts'
ZONE1_IP = '<ZONE1_PRIVATE_IP>'
SSH_KEY = '/home/ec2-user/.ssh/zone3_to_zone1'
MARKER_DIR = '/tmp/transfer-markers'
STAGE_DIR = '/tmp/transfer-stage'
LOG = '[Zone3TransferAgent v1.0.3]'

os.makedirs(MARKER_DIR, exist_ok=True)
os.makedirs(STAGE_DIR, exist_ok=True)
print(f'{LOG} Started - watching {ARTIFACTS_DIR}', flush=True)

def transfer(src, dst_name):
    staged = f'{STAGE_DIR}/{dst_name}'
    shutil.copy2(src, staged)
    os.chmod(staged, 0o644)
    cmd = ['sudo', '-u', 'ec2-user', 'scp', '-i', SSH_KEY, '-o', 'StrictHostKeyChecking=no', staged, f'ec2-user@{ZONE1_IP}:/tmp/incoming/{dst_name}']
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
    cmd = ['sudo', '-u', 'ec2-user', 'scp', '-i', SSH_KEY, '-o', 'StrictHostKeyChecking=no', staged, f'ec2-user@{ZONE1_IP}:/tmp/incoming/{dst_name}']
    r = subprocess.run(cmd, capture_output=True)
    os.remove(staged)
    if r.returncode == 0:
        print(f'{LOG} Transferred: {dst_name}', flush=True)
        return True
    print(f'{LOG} Failed: {dst_name} - {r.stderr.decode().strip()}', flush=True)
    return False

def gen_local_recipe(short_name, ver, py_filename):
    """生成不含S3 URI的本地recipe"""
    cap_name = short_name[0].upper() + short_name[1:]
    return f"""---
RecipeFormatVersion: '2020-01-25'
ComponentName: com.example.{cap_name}
ComponentVersion: '{ver}'
Manifests:
  - Platform:
      os: linux
    Lifecycle:
      Run: python3 -u {{artifacts:path}}/{py_filename}
"""

while True:
    try:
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
                    recipe = gen_local_recipe(short, ver, py_name)
                    recipe_name = f'{short}-recipe-{ver}.yaml'
                    ok = transfer_text(recipe, recipe_name)
                if ok:
                    open(marker, 'w').close()
                    print(f'{LOG} SUCCESS: {comp_name} v{ver}', flush=True)
        time.sleep(5)
    except Exception as e:
        print(f'{LOG} Error: {e}', flush=True)
        time.sleep(5)
