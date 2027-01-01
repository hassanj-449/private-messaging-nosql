"""A simulated phone or laptop. It keeps its own copy of a chat, like a real app."""
import uuid

from messaging import sync


class Device:
    def __init__(self, stores, gateway, user_id, name):
        self.stores, self.gateway = stores, gateway
        self.user_id, self.name = user_id, name
        self.chats = {}             # chat -> {seq: text shown on screen}
        self.seen = {}              # chat -> numbers already handled
        self.duplicates_ignored = 0

    def send(self, chat, body=None, times=1, **options):
        """Send a message. times > 1 simulates retries: every retry reuses the same ID."""
        message_id = str(uuid.uuid4())
        return [self.gateway.send(chat, self.user_id, self.name, message_id, body, **options) for _ in range(times)]

    def sync(self, chat, confirmation_lost=False):
        """Fetch what is missing, show it, then confirm. Returns the number of events received."""
        received = 0
        while rows := sync.missing(self.stores, chat, self.user_id, self.name):
            received += len(rows)
            for row in rows:
                self._show(chat, row)
            if confirmation_lost:       # the network dropped: the server will send these again
                break
            sync.confirm(self.stores.mongo, chat, self.user_id, self.name, rows[-1].seq)
        return received

    def _show(self, chat, row):
        seen = self.seen.setdefault(chat, set())
        if row.seq in seen:
            self.duplicates_ignored += 1
            return
        seen.add(row.seq)
        screen = self.chats.setdefault(chat, {})
        if row.kind == "message":
            screen[row.seq] = "(deleted)" if row.deleted else row.body
        elif row.target_seq in screen and screen[row.target_seq] != "(deleted)":
            screen[row.target_seq] = "(deleted)" if row.kind == "delete" else row.body

    def screen(self, chat):
        return [text for _, text in sorted(self.chats.get(chat, {}).items())]
