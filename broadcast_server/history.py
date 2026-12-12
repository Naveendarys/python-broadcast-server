"""Room history in SQLite. Use ':memory:' for a throwaway store."""
import sqlite3


class History:
    def __init__(self, path: str = ":memory:"):
        self.db = sqlite3.connect(path)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=NORMAL")
        self.db.execute("CREATE TABLE IF NOT EXISTS messages ("
                        "id INTEGER PRIMARY KEY, room TEXT NOT NULL, sender TEXT NOT NULL,"
                        "text TEXT NOT NULL, ts REAL NOT NULL)")
        self.db.execute("CREATE INDEX IF NOT EXISTS idx_messages_room ON messages(room, id)")

    def add(self, room: str, sender: str, text: str, ts: float) -> None:
        with self.db:
            self.db.execute("INSERT INTO messages (room, sender, text, ts) VALUES (?,?,?,?)",
                            (room, sender, text, ts))

    def recent(self, room: str, limit: int) -> list:
        rows = self.db.execute("SELECT sender, text, ts FROM messages WHERE room=? ORDER BY id DESC LIMIT ?",
                               (room, limit)).fetchall()
        return [{"from": s, "text": t, "ts": ts} for s, t, ts in reversed(rows)]

    def close(self) -> None:
        self.db.close()
