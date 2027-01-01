import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace

import pytest
import redis

from messaging import config, groups, sync
from messaging.gateway import Gateway, RateLimited


def rows(stores, chat, buckets=1):
    return [r for b in range(buckets) for r in stores.cassandra.execute(
        "SELECT * FROM messages_by_conversation WHERE conversation_id = %s AND bucket = %s", (chat, b))]


# ---------------------------------------------------------------- duplicates and crashes

def test_retry_is_stored_once(stores, running_writer, phone, chat, people, wait_for):
    ana = phone(people[0])
    assert ana.send(chat, "hi", times=3) == ["accepted", "duplicate", "duplicate"]
    ana.send(chat, "last")
    wait_for(chat, 2)
    assert [r.body for r in rows(stores, chat)] == ["hi", "last"]


def test_without_redis_cassandra_still_blocks_duplicates(stores, running_writer, phone, chat, people, wait_for):
    no_redis = replace(stores, redis=redis.Redis(host="localhost", port=1, socket_connect_timeout=0.2))
    ana = phone(people[0])
    ana.gateway = Gateway(no_redis)
    assert ana.send(chat, "hi", times=3) == ["accepted"] * 3
    ana.send(chat, "last")
    wait_for(chat, 2)
    time.sleep(0.5)
    assert [r.body for r in rows(stores, chat)] == ["hi", "last"]


def test_same_event_twice_keeps_its_number(stores, writer, chat, make_event):
    event = make_event()
    assert writer.store(event) == writer.store(event) == 1
    assert len(rows(stores, chat)) == 1


def test_crash_between_the_two_writes_is_repaired(stores, writer, chat, make_event):
    event = make_event("almost lost")
    writer._number_for(event)           # the ID is saved, then the program "crashes"
    assert rows(stores, chat) == []
    writer.store(event)                 # Kafka sends the event again
    assert [(r.seq, r.body) for r in rows(stores, chat)] == [(1, "almost lost")]


def test_kafka_down_means_not_accepted(stores, chat, people, monkeypatch):
    gateway = Gateway(stores)
    monkeypatch.setattr(gateway, "_publish", lambda event: (_ for _ in ()).throw(ConnectionError()))
    message_id = str(uuid.uuid4())
    with pytest.raises(ConnectionError):
        gateway.send(chat, people[0], "phone", message_id, "hi")
    monkeypatch.undo()
    assert gateway.send(chat, people[0], "phone", message_id, "hi") == "accepted"   # not "duplicate"


# ---------------------------------------------------------------- order

def test_two_writers_never_share_a_number(stores, writer, chat, make_event):
    events = [make_event(str(i)) for i in range(40)]
    with ThreadPoolExecutor(4) as pool:
        numbers = list(pool.map(writer.store, events))
    assert sorted(numbers) == list(range(1, 41))
    assert len(rows(stores, chat)) == 40


def test_order_is_kept_across_buckets_and_pages(stores, writer, phone, chat, people, make_event, monkeypatch):
    monkeypatch.setattr(config, "BUCKET_SIZE", 3)
    monkeypatch.setattr(config, "PAGE_SIZE", 4)
    for i in range(1, 11):
        writer.store(make_event(str(i)))
    assert len(rows(stores, chat, buckets=4)) == 10
    ben = phone(people[1])
    assert ben.sync(chat) == 10
    assert ben.screen(chat) == [str(i) for i in range(1, 11)]


# ---------------------------------------------------------------- offline devices

def test_offline_device_gets_only_what_it_missed(writer, phone, chat, people, make_event):
    ben, laptop = phone(people[1]), phone(people[1], "laptop")
    writer.store(make_event("one"))
    assert ben.sync(chat) == 1
    writer.store(make_event("two"))
    writer.store(make_event("three"))
    assert ben.sync(chat) == 2
    assert ben.sync(chat) == 0
    assert laptop.sync(chat) == 3       # each device has its own position
    assert ben.screen(chat) == laptop.screen(chat) == ["one", "two", "three"]


def test_lost_confirmation_does_not_show_a_message_twice(writer, phone, chat, people, make_event):
    writer.store(make_event("one"))
    ben = phone(people[1])
    ben.sync(chat, confirmation_lost=True)
    assert ben.sync(chat) == 1          # sent again...
    assert ben.duplicates_ignored == 1
    assert ben.screen(chat) == ["one"]  # ...but shown once


def test_position_never_moves_back_or_past_the_end(stores, writer, chat, people, make_event):
    for _ in range(3):
        writer.store(make_event())
    db, ben = stores.mongo, people[1]
    sync.confirm(db, chat, ben, "phone", 999)
    sync.confirm(db, chat, ben, "phone", 1)     # an old confirmation arrives late
    assert sync.position(db, chat, ben, "phone") == 3


def test_receipts(stores, writer, phone, chat, people, make_event):
    writer.store(make_event())
    db, (ana, ben, _) = stores.mongo, people
    assert sync.receipts(db, chat, 1, ana) == {"delivered": 0, "read": 0}
    phone(ben).sync(chat)
    phone(ben, "laptop").sync(chat)
    assert sync.receipts(db, chat, 1, ana) == {"delivered": 1, "read": 0}   # one person, two devices
    sync.mark_read(db, chat, ben, 1)
    assert sync.receipts(db, chat, 1, ana) == {"delivered": 1, "read": 1}


# ---------------------------------------------------------------- members

def test_joining_twice_creates_one_membership(stores, chat, people):
    db, ben = stores.mongo, people[1]
    assert groups.add_members(db, chat, [ben]) == 0
    assert db.memberships.count_documents({"conversationId": chat, "userId": ben}) == 1


def test_strangers_and_removed_members_are_refused(stores, phone, chat, people):
    _, ben, carl = people
    groups.remove_member(stores.mongo, chat, ben)
    for user in (ben, carl):
        with pytest.raises(groups.NotAllowed):
            phone(user).send(chat, "let me in")
        with pytest.raises(groups.NotAllowed):
            phone(user).sync(chat)


def test_new_member_does_not_see_older_messages(stores, writer, phone, chat, people, make_event):
    writer.store(make_event("before"))
    groups.add_members(stores.mongo, chat, [people[2]])
    writer.store(make_event("after"))
    carl = phone(people[2])
    carl.sync(chat)
    assert carl.screen(chat) == ["after"]


def test_chat_list_shows_latest_first(stores, writer, chat, people, make_event):
    groups.create_chat(stores.mongo, chat + "-b", people[0])
    now = int(time.time() * 1000)
    writer.store(make_event(accepted_at=now + 5000))
    assert [c["_id"] for c in groups.chat_list(stores.mongo, people[0])] == [chat, chat + "-b"]


# ---------------------------------------------------------------- edits, deletes, limits

def test_edit_and_delete(stores, writer, phone, chat, people, make_event):
    early, late = phone(people[1]), phone(people[1], "laptop")
    writer.store(make_event("helo"))
    early.sync(chat)
    writer.store(make_event("hello", kind="edit", target_seq=1))
    early.sync(chat)
    assert early.screen(chat) == ["hello"]
    writer.store(make_event(None, kind="delete", target_seq=1))
    early.sync(chat)
    late.sync(chat)
    assert early.screen(chat) == late.screen(chat) == ["(deleted)"]
    assert [r.body for r in rows(stores, chat)] == [None, None, None]   # the text is really gone


def test_only_the_author_can_edit_or_delete(writer, phone, chat, people, make_event):
    writer.store(make_event("mine"))
    with pytest.raises(groups.NotAllowed):
        phone(people[1]).send(chat, "yours", kind="edit", target_seq=1)
    with pytest.raises(groups.NotAllowed):
        phone(people[1]).send(chat, kind="delete", target_seq=1)
    assert phone(people[0]).send(chat, "fixed", kind="edit", target_seq=1) == ["accepted"]


def test_rate_limit(phone, chat, people, monkeypatch):
    monkeypatch.setattr(config, "RATE_LIMIT", 2)
    monkeypatch.setattr(config, "RATE_WINDOW", 3600)
    ana = phone(people[0])
    ana.send(chat, "1")
    ana.send(chat, "2")
    with pytest.raises(RateLimited):
        ana.send(chat, "3")


@pytest.mark.parametrize("text", [None, "", "x" * (config.MAX_BODY + 1)])
def test_bad_text_is_refused(phone, chat, people, text):
    with pytest.raises(ValueError):
        phone(people[0]).send(chat, text)


def test_presence(stores, people, monkeypatch):
    monkeypatch.setattr(config, "PRESENCE_SECONDS", 1)
    sync.heartbeat(stores.redis, people[0])
    assert sync.is_online(stores.redis, people[0])
    time.sleep(1.2)
    assert not sync.is_online(stores.redis, people[0])
