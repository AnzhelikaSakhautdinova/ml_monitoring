"""Run on the laptop: exercise both Grafana alerts, always restore ordinary stream."""
import base64
import json
from pathlib import Path
import shutil
import subprocess
import time
from urllib.request import Request,build_opener,ProxyHandler

ROOT=Path(__file__).resolve().parents[1]
DOCKER=shutil.which('docker') or str(Path.home()/'.docker/bin/docker')

def command(*args):
    return [DOCKER,'compose',*args]

def state(uid,desired):
    deadline=time.monotonic()+150
    opener=build_opener(ProxyHandler({}))
    while time.monotonic()<deadline:
        request=Request('http://127.0.0.1:3005/api/prometheus/grafana/api/v1/rules',headers={'Authorization':'Basic '+base64.b64encode(b'admin:admin').decode()})
        with opener.open(request,timeout=20) as response:data=json.load(response)
        for group in data['data']['groups']:
            for rule in group['rules']:
                if rule['uid']==uid and rule['state']==desired:
                    return rule
        time.sleep(2)
    raise AssertionError(f'Alert {uid} did not become {desired}')

def main():
    report={}
    try:
        subprocess.run(command('stop','stream'),cwd=ROOT,check=True)
        print('Waiting for stopped-stream alert...',flush=True)
        report['stream_stopped']=state('stream-stopped','firing')
    finally:
        subprocess.run(command('start','stream'),cwd=ROOT,check=True)
    state('stream-stopped','inactive')
    process=subprocess.Popen(command('exec','-T','airflow','python','-m','scripts.provoke_fraud','--seconds','90'),cwd=ROOT)
    try:
        print('Waiting for fraud-rate alert...',flush=True)
        report['fraud_high']=state('fraud-high','firing')
    finally:
        if process.poll() is None:
            process.wait(timeout=120)
    if process.returncode:raise RuntimeError('High-score generator failed')
    state('fraud-high','inactive')
    report.update(passed=True,ordinary_stream_restored=True)
    (ROOT/'reports/alerts_check.json').write_text(json.dumps(report,indent=2)+'\n')
    print('PASS: both alerts fired and recovered',flush=True)

if __name__=='__main__':main()
