"""All settings in one place."""
import os

KAFKA = os.getenv("KAFKA", "localhost:9092")
CASSANDRA = os.getenv("CASSANDRA", "localhost")
MONGO = os.getenv("MONGO", "mongodb://localhost:27017")
REDIS = os.getenv("REDIS", "redis://localhost:6379")

TOPIC = "chat-events"
PARTITIONS = 6
REPLICAS = 1             # 1 on a laptop; the design uses 3

BUCKET_SIZE = 1000       # messages per Cassandra partition, so a busy chat never makes a huge one
PAGE_SIZE = 200          # messages sent to a device in one sync
MAX_BODY = 4000          # characters

DEDUPE_SECONDS = 24 * 3600
PRESENCE_SECONDS = 30
RATE_LIMIT = 300         # messages per user...
RATE_WINDOW = 60         # ...in this many seconds
