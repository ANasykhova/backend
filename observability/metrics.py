from prometheus_client import Counter, Gauge, Histogram

# Миллисекундные бакеты различают попадания в Redis, секундные охватывают таймаут и задержку модели до 6 с.
BUCKETS = (.001, .005, .01, .025, .05, .1, .2, .3, .5, 1, 2, 3, 5, 6, 10)
requests = Counter("http_requests_total", "HTTP responses", ["method", "path", "status"])
latency = Histogram("http_request_duration_seconds", "HTTP latency", ["method", "path"], buckets=BUCKETS)
in_flight = Gauge("http_in_flight_requests", "Active HTTP requests")
predictions = Counter("model_predictions_total", "Model outcomes", ["result"])
model_time = Histogram("model_prediction_duration_seconds", "Model latency", buckets=BUCKETS)
cache_requests = Counter("cache_requests_total", "Cache lookups and errors", ["result"])
messages = Counter("moderation_messages_total", "Worker outcomes", ["status"])
retries = Counter("moderation_retries_total", "Worker retries")
dlq = Counter("moderation_dlq_total", "Confirmed dead letters")
e2e = Histogram("moderation_task_e2e_seconds", "Task time to terminal state", buckets=(*BUCKETS, 30, 60, 300, 600))
outbox_size = Gauge("outbox_unpublished", "Unpublished outbox events")
outbox_age = Gauge("outbox_oldest_unpublished_age_seconds", "Oldest unpublished event age")
pool_waiters = Gauge("db_pool_waiters", "Requests acquiring a PostgreSQL connection")
model_in_flight = Gauge("model_in_flight", "Active synchronous model calls")
model_rejected = Counter("model_rejected_total", "Synchronous calls rejected before inference")
