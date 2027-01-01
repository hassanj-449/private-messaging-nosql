"""The door of the system: checks a message, then writes it to Kafka.

A message is "accepted" (one grey tick) once Kafka has stored it, not before.
"""
import json
import logging
import time

import redis
from confluent_kafka import Producer

from messaging import config
from messaging.groups import NotAllowed, require_member

log = logging.getLogger(__name__)


class RateLimited(Exception):
    """The user sent too many messages in a short time."""


class Gateway:
    def __init__(self, stores):
        self.stores = stores
        # acks=all: Kafka answers only when all its in-sync copies have the message.
        self.producer = Producer({"bootstrap.servers": config.KAFKA, "acks": "all",
                                  "enable.idempotence": True, "linger.ms": 0})

    def send(self, conversation_id, user_id, device, client_msg_id, body=None, kind="message", target_seq=None):
        """Accept one event. Returns "accepted", or "duplicate" if this ID was accepted before.

        kind is "message", "edit" or "delete". An edit or delete names its message with target_seq.
        """
        self._check(conversation_id, user_id, body, kind, target_seq)
        sender_device = f"{user_id}:{device}"
        dedupe_key = f"sent:{sender_device}:{client_msg_id}"
        if self._redis(lambda r: r.exists(dedupe_key)):
            return "duplicate"
        self._limit_rate(user_id)

        self._publish({"conversation_id": conversation_id, "sender_id": user_id, "sender_device": sender_device,
                       "client_msg_id": client_msg_id, "kind": kind, "target_seq": target_seq, "body": body,
                       "accepted_at": int(time.time() * 1000)})
        # Written only after Kafka said yes. If we wrote it before and then crashed, the phone's
        # retry would look like a duplicate and the message would be lost.
        self._redis(lambda r: r.set(dedupe_key, 1, ex=config.DEDUPE_SECONDS))
        return "accepted"

    def _check(self, conversation_id, user_id, body, kind, target_seq):
        require_member(self.stores.mongo, conversation_id, user_id)
        if kind not in ("message", "edit", "delete"):
            raise ValueError(f"unknown kind: {kind}")
        if kind != "delete" and not (body and len(body) <= config.MAX_BODY):
            raise ValueError(f"the text must have 1 to {config.MAX_BODY} characters")
        if kind != "message":
            if target_seq is None:
                raise ValueError(f"{kind} needs target_seq")
            target = self.stores.cassandra.execute(
                "SELECT sender_id, kind FROM messages_by_conversation "
                "WHERE conversation_id = %s AND bucket = %s AND seq = %s",
                (conversation_id, target_seq // config.BUCKET_SIZE, target_seq)).one()
            if target is None or target.kind != "message" or target.sender_id != user_id:
                raise NotAllowed("only the author can edit or delete a message")

    def _publish(self, event):
        errors = []
        # Same key = same partition, so Kafka keeps the events of one chat in order.
        self.producer.produce(config.TOPIC, key=event["conversation_id"], value=json.dumps(event),
                              on_delivery=lambda error, _: errors.append(error))
        self.producer.flush(30)
        if not errors or errors[0] is not None:
            raise ConnectionError("Kafka did not confirm the message: retry with the same ID")

    def _limit_rate(self, user_id):
        key = f"rate:{user_id}:{int(time.time()) // config.RATE_WINDOW}"

        def count(r):
            pipe = r.pipeline()
            pipe.incr(key)
            pipe.expire(key, config.RATE_WINDOW * 2)
            return pipe.execute()[0]
        if (self._redis(count) or 0) > config.RATE_LIMIT:
            raise RateLimited(user_id)

    def _redis(self, action):
        """Redis is only a shortcut here: if it is down we go on, and Cassandra still blocks duplicates."""
        try:
            return action(self.stores.redis)
        except redis.RedisError as error:
            log.warning("Redis unavailable: %s", error)
            return None
