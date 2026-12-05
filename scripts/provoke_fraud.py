"""Generate real high-scoring transactions to exercise the fraud-rate alert."""
import argparse
import itertools
import json
import time
import uuid
from app.worker import Scorer
from app.broker import producer,publish
from pipeline import storage

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--seconds',type=int,default=75)
    args=parser.parse_args()
    model=Scorer()
    with storage.connect() as connection:
        candidates=[json.loads(r[0]) for r in connection.execute("SELECT payload FROM transactions WHERE json_extract(payload,'$.target')=1 LIMIT 100")]
    selected=[row for row in candidates if model.score({'transaction_id':'select','data':row})['fraud_flag']==1]
    if not selected:raise RuntimeError('No high-scoring real examples; cannot exercise alert')
    client=producer(); deadline=time.monotonic()+args.seconds
    for row in itertools.cycle(selected):
        if time.monotonic()>=deadline:break
        tid='alert-check-'+uuid.uuid4().hex
        publish(client,'transactions',{'transaction_id':tid,'data':row},tid)
        time.sleep(.05)
    print('High-score stream finished; ordinary stream was not modified')

if __name__=='__main__':main()
