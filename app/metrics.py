from prometheus_client import Counter, Gauge, Histogram

PROCESSED = Counter('fraud_processed', 'Successfully delivered scored transactions')
LATENCY = Histogram('fraud_processing_seconds', 'Feature preparation, inference and Kafka delivery', buckets=(.005,.01,.025,.05,.1,.25,.5,1,2,5))
SCORES = Histogram('fraud_score', 'Predicted probabilities', buckets=(.1,.2,.3,.4,.5,.6,.7,.8,.9,1))
FRAUD = Counter('fraud_flagged', 'Flagged transactions')
RELOADS = Counter('fraud_model_loads', 'Successful model loads', ['version'])
LAST = Gauge('fraud_last_processed_timestamp', 'Last successfully processed transaction Unix time')
UNCERTAIN = Counter('fraud_uncertain', 'Scores between 0.4 and 0.6; review workload proxy')
