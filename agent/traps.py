"""Cooperative parent-frame suspension, committed with its completed tool step."""
import json

from .packet import encode


def initialize(store):
    columns = {row[1] for row in store.db.execute("PRAGMA table_info(context_views)")}
    if "trap_enabled" not in columns:
        store.db.execute("ALTER TABLE context_views ADD COLUMN trap_enabled INTEGER NOT NULL DEFAULT 0")
    store.db.execute("""CREATE TABLE IF NOT EXISTS context_blockers (
        cursor TEXT PRIMARY KEY REFERENCES context_branches(id),
        context TEXT NOT NULL REFERENCES context_nodes(id), question TEXT NOT NULL,
        options TEXT NOT NULL, evidence TEXT NOT NULL)""")
    store.db.commit()


def validate(store, cursor, arguments):
    from .probes import probe, validate_evidence
    if probe(store, cursor):
        raise PermissionError("trap_blocked is only available in a parent frame; return_probe first")
    if not isinstance(arguments, dict) or arguments.keys() - {"question", "options", "evidence"}:
        raise ValueError("unexpected trap_blocked arguments")
    question = arguments.get("question")
    options = arguments.get("options", [])
    if not isinstance(question, str) or not question.strip() or len(question) > 1000:
        raise ValueError("question must contain 1..1000 characters")
    if (not isinstance(options, list) or len(options) > 5
            or any(not isinstance(item, str) or not item.strip() for item in options)
            or len(set(options)) != len(options)):
        raise ValueError("options must contain 0..5 distinct nonempty strings")
    evidence = arguments.get("evidence", [])
    if isinstance(evidence, list):
        # Bare references also carry an authenticated default excerpt for the contact.
        evidence = [({**item, "offset": 0, "limit": 400} if isinstance(item, dict) and
            not set(item) & {"offset", "limit", "start_line", "end_line"} else item) for item in evidence]
    return {"question": question, "options": options,
            "evidence": validate_evidence(store, cursor, evidence, required=False)}


def blocked(store, cursor):
    row = store.db.execute("SELECT context, question, options, evidence FROM context_blockers WHERE cursor=?",
                           (cursor,)).fetchone()
    return {"context_id": row[0], "question": row[1], "options": json.loads(row[2]),
            "evidence": json.loads(row[3])} if row else None


def suspend(store, claim, head, action):
    store.db.execute("UPDATE context_execution SET phase='WAITING' WHERE branch=?", (claim.branch_id,))
    store.db.execute("INSERT INTO context_blockers VALUES (?, ?, ?, ?, ?)",
        (claim.branch_id, head, action["question"], encode(action["options"]), encode(action["evidence"])))
