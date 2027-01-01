"""Chats and their members (MongoDB)."""
from datetime import datetime, timezone

from pymongo.errors import BulkWriteError


class NotAllowed(Exception):
    """The user is not a member, or may not do this."""


def create_chat(db, conversation_id, owner_id, member_ids=()):
    db.conversations.insert_one({"_id": conversation_id, "lastSeq": 0,
                                 "lastActivityAt": datetime.now(timezone.utc)})
    add_members(db, conversation_id, [owner_id], role="admin")
    add_members(db, conversation_id, member_ids)


def add_members(db, conversation_id, user_ids, role="member"):
    """Add users and return how many were new. Adding someone twice changes nothing."""
    last_seq = db.conversations.find_one({"_id": conversation_id})["lastSeq"]
    members = [{"_id": f"{conversation_id}:{user}", "conversationId": conversation_id, "userId": user,
                "role": role, "joinedSeq": last_seq, "readUpTo": last_seq} for user in user_ids]
    if not members:
        return 0
    try:
        return len(db.memberships.insert_many(members, ordered=False).inserted_ids)
    except BulkWriteError as error:
        if any(e["code"] != 11000 for e in error.details["writeErrors"]):   # 11000 = already exists
            raise
        return error.details["nInserted"]


def remove_member(db, conversation_id, user_id):
    db.memberships.delete_one({"conversationId": conversation_id, "userId": user_id})


def require_member(db, conversation_id, user_id):
    member = db.memberships.find_one({"conversationId": conversation_id, "userId": user_id})
    if member is None:
        raise NotAllowed(f"{user_id} is not a member of {conversation_id}")
    return member


def chat_list(db, user_id):
    """The chats of a user, most recent first."""
    ids = [m["conversationId"] for m in db.memberships.find({"userId": user_id})]
    return list(db.conversations.find({"_id": {"$in": ids}}).sort("lastActivityAt", -1))
