"""Connects to the four systems and creates their tables, indexes and topic."""
from dataclasses import dataclass
from typing import Any

import redis
from cassandra import ConsistencyLevel
from cassandra.cluster import EXEC_PROFILE_DEFAULT, Cluster, ExecutionProfile
from confluent_kafka import KafkaException
from confluent_kafka.admin import AdminClient, NewTopic
from pymongo import ASCENDING, MongoClient, WriteConcern

from messaging import config

CASSANDRA_TABLES = [
    # The messages of one chat, in order. One partition holds one bucket of a chat.
    """CREATE TABLE IF NOT EXISTS messages_by_conversation (
           conversation_id text, bucket int, seq bigint,
           kind text, target_seq bigint, sender_id text, body text,
           deleted boolean, accepted_at timestamp,
           PRIMARY KEY ((conversation_id, bucket), seq))""",
    # Which message IDs were already stored, and under which number. Blocks duplicates.
    """CREATE TABLE IF NOT EXISTS message_ids (
           sender_device text, client_msg_id text, conversation_id text, seq bigint,
           PRIMARY KEY ((sender_device, client_msg_id)))""",
    # The last number given out in each chat.
    """CREATE TABLE IF NOT EXISTS conversation_seq (
           conversation_id text PRIMARY KEY, last_seq bigint)""",
]


@dataclass
class Stores:
    cassandra: Any
    mongo: Any
    redis: Any

    def close(self):
        self.cassandra.cluster.shutdown()
        self.mongo.client.close()
        self.redis.close()


def connect():
    # QUORUM = a majority of the copies must answer. With 3 copies: 2 + 2 > 3, so a read
    # always meets the latest write.
    profile = ExecutionProfile(consistency_level=ConsistencyLevel.QUORUM, request_timeout=30)
    session = Cluster([config.CASSANDRA], execution_profiles={EXEC_PROFILE_DEFAULT: profile}).connect()
    session.execute("CREATE KEYSPACE IF NOT EXISTS chat WITH replication = "
                    f"{{'class': 'SimpleStrategy', 'replication_factor': {config.REPLICAS}}}")
    session.set_keyspace("chat")
    for table in CASSANDRA_TABLES:
        session.execute(table)

    db = MongoClient(config.MONGO).get_database("chat", write_concern=WriteConcern("majority"))
    # A user can't be in the same chat twice, even if two requests arrive together.
    db.memberships.create_index([("conversationId", ASCENDING), ("userId", ASCENDING)], unique=True)
    db.memberships.create_index([("userId", ASCENDING)])
    db.positions.create_index([("conversationId", ASCENDING), ("seq", ASCENDING)])

    create_topic()
    return Stores(session, db, redis.from_url(config.REDIS, decode_responses=True))


def create_topic():
    admin = AdminClient({"bootstrap.servers": config.KAFKA})
    topic = NewTopic(config.TOPIC, config.PARTITIONS, config.REPLICAS)
    try:
        admin.create_topics([topic])[config.TOPIC].result(timeout=30)
    except KafkaException as error:
        if error.args[0].name() != "TOPIC_ALREADY_EXISTS":
            raise
