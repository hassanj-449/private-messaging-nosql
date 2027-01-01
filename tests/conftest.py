"""The tests use the real databases, so start them first: see the README."""
import threading
import time
import uuid

import pytest

from messaging.device import Device
from messaging.gateway import Gateway
from messaging.groups import create_chat
from messaging.stores import connect
from messaging.writer import Writer


@pytest.fixture(scope="session")
def stores():
    connected = connect()
    yield connected
    connected.close()


@pytest.fixture(scope="session")
def gateway(stores):
    return Gateway(stores)


@pytest.fixture(scope="session")
def writer(stores):
    return Writer(stores)


@pytest.fixture(scope="session")
def running_writer(writer):
    stop = threading.Event()
    thread = threading.Thread(target=writer.run, args=(stop.is_set,))
    thread.start()
    yield
    stop.set()
    thread.join(15)


@pytest.fixture
def people():
    """Names that no other test uses."""
    tag = uuid.uuid4().hex[:8]
    return [f"{name}-{tag}" for name in ("ana", "ben", "carl")]


@pytest.fixture
def chat(stores, people):
    conversation_id = f"chat-{uuid.uuid4().hex[:8]}"
    create_chat(stores.mongo, conversation_id, people[0], [people[1]])
    return conversation_id


@pytest.fixture
def phone(stores, gateway):
    return lambda user, name="phone": Device(stores, gateway, user, name)


@pytest.fixture
def make_event(chat, people):
    def make(text="hello", **changes):
        return {"conversation_id": chat, "sender_id": people[0], "sender_device": f"{people[0]}:phone",
                "client_msg_id": str(uuid.uuid4()), "kind": "message", "target_seq": None, "body": text,
                "accepted_at": int(time.time() * 1000), **changes}
    return make


@pytest.fixture
def wait_for(stores):
    """Wait until the writer has stored this many events in a chat."""
    def wait(chat, seq, seconds=30):
        end = time.time() + seconds
        while stores.mongo.conversations.find_one({"_id": chat})["lastSeq"] < seq:
            assert time.time() < end, f"{chat} did not reach number {seq}"
            time.sleep(0.05)
    return wait
