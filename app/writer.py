import os
import time
import math
import psycopg
from prometheus_client import Counter, Histogram, start_http_server
from app.broker import run

WRITTEN = Counter('writer_scores', 'Committed unique results')
FLAGS = Counter('writer_fraud', 'Committed flagged results')
LATENCY = Histogram('writer_insert_seconds', 'Database commit latency')
SCORES = Histogram('writer_score', 'Committed score distribution', buckets=(.1,.2,.3,.4,.5,.6,.7,.8,.9,1))


def write(value):
    required = {'transaction_id','score','fraud_flag','model_version','us_state','merch','cat_id'}
    if not isinstance(value,dict) or not required.issubset(value):
        raise ValueError('Invalid score schema')
    score = value['score']
    if isinstance(score,bool) or not isinstance(score,(float,int)) or not math.isfinite(score) or not 0 <= score <= 1:
        raise ValueError('Invalid score')
    if type(value['fraud_flag']) is not int or value['fraud_flag'] not in (0,1):
        raise ValueError('Invalid flag')
    for key in required-{'score','fraud_flag'}:
        if not isinstance(value[key],str) or not value[key].strip() or '\x00' in value[key]:
            raise ValueError(f'Invalid {key}')
    started=time.perf_counter()
    with psycopg.connect(os.environ['PG_DSN']) as connection:
        inserted=connection.execute('INSERT INTO scores(transaction_id,score,fraud_flag,model_version,us_state,merch,cat_id) VALUES (%s,%s,%s,%s,%s,%s,%s) ON CONFLICT(transaction_id) DO NOTHING RETURNING id', tuple(value[k] for k in ['transaction_id','score','fraud_flag','model_version','us_state','merch','cat_id'])).fetchone()
    if inserted:
        WRITTEN.inc();FLAGS.inc(value['fraud_flag']);SCORES.observe(score)
    LATENCY.observe(time.perf_counter()-started)


if __name__=='__main__':
    start_http_server(9102)
    run('scores','hw5-writer',write)
