"""Immutable initial workspace projection, frozen in the view's creation transaction."""
import json

from .packet import encode
from .snapshots import tree_for


def initialize(store):
    columns = {row[1] for row in store.db.execute("PRAGMA table_info(context_views)")}
    if "capsule" not in columns:
        store.db.execute("ALTER TABLE context_views ADD COLUMN capsule TEXT")
        store.db.commit()


def freeze(store, root):
    """Freeze once after copying files and inserting any handoff/recomposition record."""
    row = store.db.execute("SELECT cursor, capsule FROM context_views WHERE root=?", (root,)).fetchone()
    if row is None:
        raise KeyError("capsule requires a composed view")
    if row[1] is not None:
        return json.loads(row[1])
    from .views import ViewContext
    reference = json.loads(ViewContext(store, store.view(root)).reference()["content"])
    reference.pop("read")
    tree = tree_for(store, root)
    entries = json.loads(store.db.execute("SELECT entries FROM artifact_trees WHERE tree_id=?", (tree,)).fetchone()[0]) if tree else []
    reference.update(workspace_tree_id=tree,
        workspace_files=[{key: item[key] for key in ("path", "size", "sha256")} for item in entries[:20]],
        workspace_file_total=len(entries), workspace_files_truncated=len(entries) > 20)
    handoff = store.db.execute("SELECT source_cursor FROM context_handoffs WHERE target=?", (root,)).fetchone()
    if handoff:
        latest = {}
        for key, tool, checked_tree in store.db.execute(
                "SELECT id, tool, tree_id FROM context_attestations WHERE branch=? ORDER BY rowid DESC", (handoff[0],)):
            if tool not in latest:
                latest[tool] = {"tool": tool, **store.attestation_status(key, tree), "tree_id": checked_tree}
        reference["handoff"]["predecessor_attestations"] = [latest[tool] for tool in sorted(latest)]
    store.db.execute("UPDATE context_views SET capsule=? WHERE root=? AND capsule IS NULL", (encode(reference), root))
    return reference
