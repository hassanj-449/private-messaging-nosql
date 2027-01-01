"""Reads events from Kafka, gives each one its number, and stores it in Cassandra.

Run it with: python -m messaging.writer
"""
import json
from datetime import datetime, timezone

from confluent_kafka import Consumer, KafkaException

from messaging import config


class Writer:
    def __init__(self, stores):
        self.cassandra = stores.cassandra
        self.mongo = stores.mongo

    def store(self, event):
        """Store one event and return its number in the chat.

        Safe to call again with the same event: after a crash, Kafka sends the event again and
        every step below either finds its earlier result or finishes the missing work.
        """
        chat = event["conversation_id"]
        seq = self._number_for(event)
        self.cassandra.execute(
            "INSERT INTO messages_by_conversation (conversation_id, bucket, seq, kind, target_seq, sender_id, "
            "body, deleted, accepted_at) VALUES (%s, %s, %s, %s, %s, %s, %s, false, %s) IF NOT EXISTS",
            (chat, seq // config.BUCKET_SIZE, seq, event["kind"], event["target_seq"], event["sender_id"],
             event["body"], event["accepted_at"]))
        if event["kind"] == "delete":
            self._erase(chat, event["target_seq"], seq)
        self.mongo.conversations.update_one(
            {"_id": chat},
            {"$max": {"lastSeq": seq,
                      "lastActivityAt": datetime.fromtimestamp(event["accepted_at"] / 1000, timezone.utc)}})
        return seq

    def _number_for(self, event):
        message_id = (event["sender_device"], event["client_msg_id"])
        known = self.cassandra.execute(
            "SELECT seq FROM message_ids WHERE sender_device = %s AND client_msg_id = %s", message_id).one()
        if known:
            return known.seq
        seq = self._next_seq(event["conversation_id"])
        result = self.cassandra.execute(
            "INSERT INTO message_ids (sender_device, client_msg_id, conversation_id, seq) "
            "VALUES (%s, %s, %s, %s) IF NOT EXISTS", (*message_id, event["conversation_id"], seq))
        row = result.one()
        return seq if row.applied else row.seq      # another writer was first: use its number

    def _next_seq(self, chat):
        """Take the next number. "IF last_seq = ..." stops two writers from taking the same one."""
        while True:
            row = self.cassandra.execute(
                "SELECT last_seq FROM conversation_seq WHERE conversation_id = %s", (chat,)).one()
            if row is None:
                result = self.cassandra.execute(
                    "INSERT INTO conversation_seq (conversation_id, last_seq) VALUES (%s, 1) IF NOT EXISTS", (chat,))
                seq = 1
            else:
                seq = row.last_seq + 1
                result = self.cassandra.execute(
                    "UPDATE conversation_seq SET last_seq = %s WHERE conversation_id = %s IF last_seq = %s",
                    (seq, chat, row.last_seq))
            if result.one().applied:
                return seq

    def _erase(self, chat, target, delete_seq):
        """Remove the text of a message and of its edits. The rows stay, marked as deleted ("tombstones")."""
        to_erase = [target]
        for bucket in range(target // config.BUCKET_SIZE, delete_seq // config.BUCKET_SIZE + 1):
            rows = self.cassandra.execute(
                "SELECT seq, target_seq FROM messages_by_conversation "
                "WHERE conversation_id = %s AND bucket = %s AND seq > %s AND seq < %s",
                (chat, bucket, target, delete_seq))
            to_erase += [row.seq for row in rows if row.target_seq == target]
        for seq in to_erase:
            self.cassandra.execute(
                "UPDATE messages_by_conversation SET body = null, deleted = true "
                "WHERE conversation_id = %s AND bucket = %s AND seq = %s IF EXISTS",
                (chat, seq // config.BUCKET_SIZE, seq))

    def run(self, should_stop=lambda: False):
        consumer = Consumer({"bootstrap.servers": config.KAFKA, "group.id": "message-writer",
                             "auto.offset.reset": "earliest", "enable.auto.commit": False})
        consumer.subscribe([config.TOPIC])
        try:
            while not should_stop():
                record = consumer.poll(0.5)
                if record is None:
                    continue
                if record.error():
                    raise KafkaException(record.error())
                self.store(json.loads(record.value()))
                # Commit after storing, never before: a crash repeats an event instead of losing it.
                consumer.commit(record, asynchronous=False)
        finally:
            consumer.close()


if __name__ == "__main__":
    from messaging.stores import connect
    Writer(connect()).run()
