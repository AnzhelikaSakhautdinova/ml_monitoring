"""Continuous replay with new event IDs; STREAM_TPS controls load."""
import csv
import itertools
import os
import time
import uuid
from app.broker import producer,publish

def main():
    with open('examples/transactions.csv') as source:
        rows=list(csv.DictReader(source))
    client=producer()
    tps=float(os.getenv('STREAM_TPS','5'))
    if tps<=0:raise ValueError('STREAM_TPS must be positive')
    for row in itertools.cycle(rows):
        tid=uuid.uuid4().hex
        publish(client,'transactions',{'transaction_id':tid,'data':row},tid)
        time.sleep(1/tps)

if __name__=='__main__':main()
