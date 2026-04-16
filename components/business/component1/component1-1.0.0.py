import time
import os

zone = open('/etc/greengrass-zone').read().strip()
version = '1.0.0'

if zone == 'zone3':
    # 三区运行业务逻辑
    while True:
        print(f'[Component1 v{version}] Running in Zone3 - {time.ctime()}', flush=True)
        time.sleep(5)
else:
    # 一区不运行
    print(f'[Component1 v{version}] Not running in Zone1', flush=True)
    time.sleep(3600)
