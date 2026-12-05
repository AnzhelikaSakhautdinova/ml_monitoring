"""Verify provisioned services and executed dashboard queries against the live stream."""
import base64
import json
import os
from pathlib import Path
import time
from urllib.parse import urlencode
from urllib.request import Request,urlopen
import psycopg

def http(url,data=None):
    headers={'Authorization':'Basic '+base64.b64encode(b'admin:admin').decode()}
    if data is not None:headers['Content-Type']='application/json'
    with urlopen(Request(url,data=json.dumps(data).encode() if data is not None else None,headers=headers),timeout=30) as response:
        return json.load(response)

def prom(expr):
    result=http('http://prometheus:9090/api/v1/query?'+urlencode({'query':expr}))
    assert result['status']=='success',result
    return result['data']['result']

def scalar(expr):
    values=prom(expr)
    assert values,expr
    return sum(float(v['value'][1]) for v in values)

def main():
    deadline=time.monotonic()+180
    while time.monotonic()<deadline:
        try:
            if scalar('fraud_processed_total')>10 and scalar('writer_scores_total')>10:break
        except Exception:pass
        time.sleep(2)
    else:raise AssertionError('No live data')
    before=scalar('fraud_processed_total');time.sleep(5);after=scalar('fraud_processed_total')
    assert after>before
    targets=prom('up')
    assert {v['metric']['job'] for v in targets if float(v['value'][1])==1}=={'scorer','writer','node'}
    dashboards={}
    for uid in ['scoring','writing','system','business']:
        dashboard=http('http://grafana:3000/api/dashboards/uid/'+uid)['dashboard']
        dashboards[uid]=dashboard['title']
        for panel in dashboard['panels']:
            if panel['datasource']['uid']=='prom':
                # Version marker is intentionally absent outside its 30-second display window.
                if panel['id']!=5 or uid!='scoring':assert prom(panel['targets'][0]['expr']),panel['title']
    with psycopg.connect(os.environ['PG_DSN']) as connection:
        state,merchant=connection.execute('SELECT us_state,merch FROM scores LIMIT 1').fetchone()
        count=connection.execute('SELECT count(*) FROM scores').fetchone()[0]
    for uid in ['writing','business']:
        dashboard=http('http://grafana:3000/api/dashboards/uid/'+uid)['dashboard']
        for panel in dashboard['panels']:
            if panel['datasource']['uid']!='pg':continue
            target=panel['targets'][0].copy()
            sql=target['rawSql'].replace('${state:sqlstring}',"'"+state.replace("'","''")+"'").replace('${merchant:sqlstring}',"'"+merchant.replace("'","''")+"'")
            target.update(datasource={'type':'postgres','uid':'pg'},rawSql=sql,intervalMs=1000,maxDataPoints=1000)
            response=http('http://grafana:3000/api/ds/query',{'queries':[target],'from':str(int((time.time()-900)*1000)),'to':str(int(time.time()*1000))})
            result=response['results']['A']
            assert not result.get('error'),result
            assert result.get('frames'),panel['title']
    rules=http('http://grafana:3000/api/v1/provisioning/alert-rules')
    assert {r['uid'] for r in rules} >= {'stream-stopped','fraud-high'}
    report={'passed':True,'scored_before':before,'scored_after':after,'stored_results':count,'dashboards':dashboards,'prometheus_jobs':[v['metric']['job'] for v in targets],'alert_rules':[r['uid'] for r in rules],'sql_panels':'Executed through Grafana PostgreSQL datasource with state/merchant filters'}
    path=Path('/opt/project/runtime/reports/monitoring_check.json');path.parent.mkdir(parents=True,exist_ok=True);path.write_text(json.dumps(report,indent=2)+'\n')
    print(json.dumps(report,indent=2));print('PASS: live metrics, four dashboards, SQL filters and provisioned alerts')

if __name__=='__main__':main()
