"""The hardest case of the design, step by step: a message to a 5,000-member group.

    docker compose run --rm app python demo.py
"""
import logging
import threading
import time
import uuid

from messaging import groups, sync
from messaging.device import Device
from messaging.gateway import Gateway
from messaging.stores import connect
from messaging.writer import Writer

MEMBERS = 5000
MESSAGES = 200


def wait_for(stores, chat, seq):
    end = time.time() + 120
    while stores.mongo.conversations.find_one({"_id": chat})["lastSeq"] < seq:
        if time.time() > end:
            raise TimeoutError("the writer is not storing messages")
        time.sleep(0.05)


def main():
    logging.getLogger("cassandra").setLevel(logging.ERROR)
    stores = connect()
    gateway = Gateway(stores)
    stop = threading.Event()
    writer = threading.Thread(target=Writer(stores).run, args=(stop.is_set,), daemon=True)
    writer.start()
    try:
        story(stores, gateway)
    finally:
        stop.set()
        writer.join(15)
        stores.close()


def story(stores, gateway):
    tag = uuid.uuid4().hex[:6]
    chat = f"group-{tag}"
    users = [f"user{i}-{tag}" for i in range(MEMBERS)]
    groups.create_chat(stores.mongo, chat, users[0], users[1:])
    print(f"1. Created a group with {stores.mongo.memberships.count_documents({'conversationId': chat}):,} members")

    sender = Device(stores, gateway, users[0], "phone")
    print("\n2. The network is bad, so the phone sends the same message 3 times")
    print("   Gateway answers:", ", ".join(sender.send(chat, "Exam moved to Monday!", times=3)))

    print(f"\n3. The sender writes {MESSAGES - 1} more messages while everybody is offline")
    start = time.time()
    for i in range(2, MESSAGES + 1):
        sender.send(chat, f"message {i}")
    wait_for(stores, chat, MESSAGES)
    stored = stores.cassandra.execute("SELECT count(*) AS n FROM messages_by_conversation "
                                      "WHERE conversation_id = %s AND bucket = 0", (chat,)).one().n
    print(f"   Stored {stored} rows in {time.time() - start:.1f} s")
    print(f"   One inbox per member would need {MESSAGES * (MEMBERS - 1):,} rows")

    print("\n4. A member comes back online, but the first confirmation is lost")
    phone = Device(stores, gateway, users[1], "phone")
    first = phone.sync(chat, confirmation_lost=True)
    second = phone.sync(chat)
    print(f"   Received {first}, then {second} again. Ignored {phone.duplicates_ignored} duplicates")
    print(f"   Messages on the screen: {len(phone.screen(chat))}")

    print("\n5. The same member opens a laptop, which has its own position")
    laptop = Device(stores, gateway, users[1], "laptop")
    print(f"   The laptop received {laptop.sync(chat)}, the phone received {phone.sync(chat)}")

    print("\n6. The sender edits message 1 and deletes message 2")
    sender.send(chat, "Exam moved to Tuesday!", kind="edit", target_seq=1)
    sender.send(chat, kind="delete", target_seq=2)
    wait_for(stores, chat, MESSAGES + 2)
    phone.sync(chat)
    print("   The phone now shows:", phone.screen(chat)[:3])

    sync.mark_read(stores.mongo, chat, users[1], 1)
    print("\n7. Ticks for message 1:", sync.receipts(stores.mongo, chat, 1, users[0]))


if __name__ == "__main__":
    main()
