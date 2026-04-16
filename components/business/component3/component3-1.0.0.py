import time
import os

zone = open('/etc/greengrass-zone').read().strip()
version = '1.0.0'

if zone == 'zone1':
    # 一区运行业务逻辑
    while True:
        print(f'[Component3 v{version}] Running in Zone1 - {time.ctime()}', flush=True)
        time.sleep(5)
else:
    # 三区不运行
    print(f'[Component3 v{version}] Not running in Zone3', flush=True)
    time.sleep(3600)
