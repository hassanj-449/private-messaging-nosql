"""Gives each device the messages it missed, and records who received and read what."""
from messaging import config
from messaging.groups import require_member


def _position_id(conversation_id, user_id, device):
    return f"{conversation_id}:{user_id}:{device}"


def position(db, conversation_id, user_id, device):
    """The last number this device confirmed. A new device starts where the user joined."""
    member = require_member(db, conversation_id, user_id)
    saved = db.positions.find_one({"_id": _position_id(conversation_id, user_id, device)})
    return max(member["joinedSeq"], saved["seq"] if saved else 0)


def missing(stores, conversation_id, user_id, device):
    """The next messages after the device's position, in order, one page at most."""
    after = position(stores.mongo, conversation_id, user_id, device)
    last = stores.mongo.conversations.find_one({"_id": conversation_id})["lastSeq"]
    rows = []
    for bucket in range((after + 1) // config.BUCKET_SIZE, last // config.BUCKET_SIZE + 1):
        rows += stores.cassandra.execute(
            "SELECT * FROM messages_by_conversation WHERE conversation_id = %s AND bucket = %s "
            "AND seq > %s AND seq <= %s LIMIT %s",
            (conversation_id, bucket, after, last, config.PAGE_SIZE - len(rows)))
        if len(rows) >= config.PAGE_SIZE:
            break
    return rows


def confirm(db, conversation_id, user_id, device, up_to):
    """The device has everything up to this number (two grey ticks). $max never moves it back."""
    require_member(db, conversation_id, user_id)
    last = db.conversations.find_one({"_id": conversation_id})["lastSeq"]
    db.positions.update_one(
        {"_id": _position_id(conversation_id, user_id, device)},
        {"$max": {"seq": min(up_to, last)},
         "$setOnInsert": {"conversationId": conversation_id, "userId": user_id}}, upsert=True)


def mark_read(db, conversation_id, user_id, up_to):
    """The user opened the chat on any device (blue ticks)."""
    require_member(db, conversation_id, user_id)
    last = db.conversations.find_one({"_id": conversation_id})["lastSeq"]
    db.memberships.update_one({"conversationId": conversation_id, "userId": user_id},
                              {"$max": {"readUpTo": min(up_to, last)}})


def receipts(db, conversation_id, seq, sender_id):
    """How many other members received and read a message."""
    others = {"conversationId": conversation_id, "userId": {"$ne": sender_id}}
    return {"delivered": len(db.positions.distinct("userId", {**others, "seq": {"$gte": seq}})),
            "read": db.memberships.count_documents({**others, "joinedSeq": {"$lt": seq}, "readUpTo": {"$gte": seq}})}


def heartbeat(r, user_id):
    """The user is online. Redis forgets it by itself if no new heartbeat comes."""
    r.set(f"online:{user_id}", 1, ex=config.PRESENCE_SECONDS)


def is_online(r, user_id):
    return bool(r.exists(f"online:{user_id}"))
