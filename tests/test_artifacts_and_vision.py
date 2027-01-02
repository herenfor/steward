"""Off-Bonsai STEWARD_ARTIFACT_DIR access, media provenance, and vision hysteresis."""
import asyncio
import base64
import hashlib
import os
import struct
import zlib
from pathlib import Path
from types import SimpleNamespace

import pytest

from agent_runtime.batch import BatchRunner
from steward import Store, Tools, Write, artifacts, config, context, llm, loop, media, session, snapshots
from steward.llm import ModelReply, ToolCall
from steward.paths import ExecutionPolicy, make_execution_policy


def _png(width: int = 12, height: int = 8, rgb: tuple[int, int, int] = (255, 119, 0)) -> bytes:
    def chunk(tag: bytes, data: bytes) -> bytes:
        return struct.pack(">I", len(data)) + tag + data + struct.pack(">I", zlib.crc32(tag + data))

    header = struct.pack(">IIBBBBB", width, height, 8, 2, 0, 0, 0)
    pixel = bytes(rgb)
    raw = (b"\0" + pixel * width) * height
    return b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", header) + chunk(b"IDAT", zlib.compress(raw)) + chunk(b"IEND", b"")


def _run_tool(tools: Tools, name: str, **arguments) -> tuple[str, list[dict]]:
    inv = tools.invocation(name, arguments, f"tid-{name}")
    if hasattr(inv.spec, "tool"):
        text = asyncio.run(inv.spec.tool())
        return text, tools.pop_media(f"tid-{name}")
    record = asyncio.run(BatchRunner(1).run([inv.spec])).records[0]
    return inv.finish(record), tools.pop_media(f"tid-{name}")


@pytest.fixture
def env_repo(tmp_path, monkeypatch):
    store_root = tmp_path / "store"
    store_root.mkdir()
    monkeypatch.setenv("STEWARD_STORE_DIR", str(store_root))
    ws = tmp_path / "workspace"
    ws.mkdir()
    (ws / "app.py").write_text("x = 1\n")
    with Store(store_root / "session.db", blob_pool=store_root / "blobs.db") as store:
        yield store, ws, store_root


def test_hysteresis_100_sequential_images_user_pinned_and_idempotent(env_repo, monkeypatch):
    store, _, _ = env_repo
    branch = store.create_root(None)
    user_img = {"mime_type": "image/png", "data": base64.b64encode(_png(10, 6, (1, 2, 3))).decode()}
    store.append_user(branch, "keep this reference", images=[user_img])

    prev_proj: list[dict] | None = None
    eviction_transitions = 0
    append_only_steps = 0

    for step in range(1, 101):
        img_bytes = _png(12 + (step % 7), 8, (step % 256, (step * 7) % 256, 42))
        img = {
            "mime_type": "image/png",
            "data": base64.b64encode(img_bytes).decode(),
            "source_key": f"frame_{step:03d}.png",
            "source_sha256": hashlib.sha256(img_bytes).hexdigest(),
        }
        store.append_node(branch, [{"role": "context", "content": f"frame {step}", "tool_media": True, "images": [img]}])
        raw_messages = store.projection(branch)
        proj = context.hydrate_images(store, raw_messages)
        if prev_proj is not None:
            if proj[:len(prev_proj)] == prev_proj:
                append_only_steps += 1
            else:
                eviction_transitions += 1
        prev_proj = proj

    assert context.MAX_ACTIVE_TOOL_MEDIA_IMAGES == 8
    assert context.TOOL_MEDIA_LOW_WATER == 4
    # Across 100 distinct sequential images: evictions occur at steps 9, 14, 19, ..., 99 -> exactly 19 times!
    assert eviction_transitions == 19
    assert append_only_steps == 80
    assert prev_proj is not None
    # User image is never evicted.
    assert len(prev_proj[0]["images"]) == 1 and prev_proj[0]["images"][0]["data"] == user_img["data"]
    # Final active tool images = last 5 (96..100).
    active_keys = [
        img["source_key"] for m in prev_proj[1:] for img in m.get("images", ())
    ]
    assert active_keys == [f"frame_{i:03d}.png" for i in range(96, 101)]
    assert all("evicted" in m["content"] and "images" not in m for m in prev_proj[1:96])

    # Idempotency: calling hydrate_images twice performs zero DB reads and produces an identical result.
    reads = []
    orig_req = store.db.request

    def spy(op, **kw):
        if op == "read_blob":
            reads.append(kw["sha256"])
        return orig_req(op, **kw)

    monkeypatch.setattr(store.db, "request", spy)
    second = context.hydrate_images(store, prev_proj)
    assert second == prev_proj
    assert reads == []


def test_same_path_revision_supersession_and_same_rev_crops(env_repo):
    store, ws, _ = env_repo
    branch = store.create_root(ws)
    tools = Tools(db=store.db, workspace=ws)
    sheet = ws / "contact_sheet.png"

    # Revision 1: two distinct crops of the same file revision must BOTH remain active.
    rev1_bytes = _png(64, 48, (200, 10, 10))
    sheet.write_bytes(rev1_bytes)
    rev1_sha = hashlib.sha256(rev1_bytes).hexdigest()

    _, imgs_crop1 = _run_tool(tools, "read", file_path="contact_sheet.png", crop=[0, 0, 20, 20])
    _, imgs_crop2 = _run_tool(tools, "read", file_path=str(sheet), crop=[20, 0, 24, 16])
    assert imgs_crop1[0]["source_key"] == "contact_sheet.png"
    assert imgs_crop2[0]["source_key"] == "contact_sheet.png"
    assert imgs_crop1[0]["source_sha256"] == rev1_sha
    assert imgs_crop2[0]["source_sha256"] == rev1_sha
    assert imgs_crop1[0]["blob_sha256"] != imgs_crop2[0]["blob_sha256"]

    store.append_node(branch, [{"role": "context", "content": "crop 1", "tool_media": True, "images": imgs_crop1}])
    store.append_node(branch, [{"role": "context", "content": "crop 2", "tool_media": True, "images": imgs_crop2}])
    proj1 = context.hydrate_images(store, store.projection(branch))
    assert len(proj1[0]["images"]) == 1 and len(proj1[1]["images"]) == 1

    # Revision 2: overwriting contact_sheet.png immediately evicts BOTH stale crops even below H = 8.
    rev2_bytes = _png(64, 48, (10, 200, 50))
    sheet.write_bytes(rev2_bytes)
    rev2_sha = hashlib.sha256(rev2_bytes).hexdigest()
    assert rev2_sha != rev1_sha

    _, imgs_rev2 = _run_tool(tools, "read", file_path="contact_sheet.png")
    assert imgs_rev2[0]["source_key"] == "contact_sheet.png"
    assert imgs_rev2[0]["source_sha256"] == rev2_sha
    store.append_node(branch, [{"role": "context", "content": "rev 2", "tool_media": True, "images": imgs_rev2}])
    proj2 = context.hydrate_images(store, store.projection(branch))
    assert "images" not in proj2[0] and "evicted" in proj2[0]["content"]
    assert "images" not in proj2[1] and "evicted" in proj2[1]["content"]
    assert len(proj2[2]["images"]) == 1 and proj2[2]["images"][0]["source_sha256"] == rev2_sha


def test_media_attachment_backward_compat_and_handoff_no_double_eviction(env_repo):
    store, _, _ = env_repo
    # Backward compatibility when provenance is absent (e.g. MCP / user images).
    plain = media.attachment({"mime_type": "image/png", "blob_sha256": "abc", "width": 10, "height": 10})
    assert plain == {"mime_type": "image/png", "blob_sha256": "abc", "width": 10, "height": 10}
    with_prov = media.attachment(
        {"mime_type": "image/png", "blob_sha256": "abc", "width": 10, "height": 10},
        source_key="artifact:render.png",
        source_sha256="deadbeef",
    )
    assert with_prov["source_key"] == "artifact:render.png" and with_prov["source_sha256"] == "deadbeef"

    # post_step_fold handoff preserves sent_messages prefix without re-evicting it.
    branch = store.create_root(None)
    store.append_user(branch, "inspect renders")
    for idx in range(7):
        raw_png = _png(10 + idx, 8, (idx * 20, 40, 80))
        img = {"mime_type": "image/png", "data": base64.b64encode(raw_png).decode()}
        store.append_node(branch, [{"role": "context", "content": f"img {idx}", "tool_media": True, "images": [img]}])
    sent = context.hydrate_images(store, store.projection(branch))
    assert sum(len(m.get("images", ())) for m in sent if m.get("tool_media")) == 7

    # Append 3 new tool images (7 + 3 = 10 > 8): sent prefix must NOT be mutated/re-evicted!
    new_tail = []
    for idx in range(7, 10):
        raw_png = _png(10 + idx, 8, (idx * 20, 90, 120))
        img = {"mime_type": "image/png", "data": base64.b64encode(raw_png).decode()}
        store.append_node(branch, [{"role": "context", "content": f"img {idx}", "tool_media": True, "images": [img]}])
    proj = store.projection(branch)
    new_tail = proj[-3:]
    history = context._hydrate_handoff_history(store, sent, new_tail)
    # Exact prefix match with sent (0 re-evictions in sent_messages).
    assert history[:len(sent)] == sent
    # Remaining budget = 8 - 7 = 1 image from new_tail hydrated, other 2 evicted.
    tail_kept = sum(len(m.get("images", ())) for m in history[len(sent):] if m.get("tool_media"))
    assert tail_kept == 1
    assert "images" not in history[len(sent)] and "evicted" in history[len(sent)]["content"]
    assert "images" not in history[len(sent) + 1] and "evicted" in history[len(sent) + 1]["content"]
    assert len(history[-1]["images"]) == 1 and "data" in history[-1]["images"][0]


def test_artifact_dir_staging_zero_bonsai_bytes_undo_and_reads(env_repo, tmp_path, monkeypatch):
    store, ws, store_root = env_repo
    art_dir = config.session_artifact_dir("sess-1", root=store_root)
    other_art = config.session_artifact_dir("sess-other", root=store_root)
    other_art.mkdir(parents=True)
    (other_art / "secret.txt").write_text("do not read\n")

    # Verify Tools.__init__ preserves policy identity and env invariance.
    policy = ExecutionPolicy(env=(("PACK", "yes"),), artifact_dir=art_dir)
    monkeypatch.setenv(artifacts.ARTIFACT_ENV, str(tmp_path / "ambient-forged"))
    tools = Tools(db=store.db, workspace=ws, policy=policy)
    assert tools.policy is policy
    assert tools.env == {"PACK": "yes"}
    assert tools.artifact_dir == art_dir
    assert not art_dir.exists()  # Lazy creation on first write / trunk bash.

    branch = store.create_root(ws)
    tree_before = store.tree_id(branch)
    blobs_path = store_root / "blobs.db"
    blobs_before = blobs_path.stat().st_size

    # 1) Write text deliverable into STEWARD_ARTIFACT_DIR -> Effect(Write.EXTERNAL), not Write.TREE.
    notes_path = art_dir / "notes.md"
    assert tools.effect("write", {"file_path": str(notes_path), "content": "v1\n"}).writes == Write.EXTERNAL
    out, _ = _run_tool(tools, "write", file_path=str(notes_path), content="hello\nworld\n")
    assert out.startswith("Wrote") and notes_path.read_text() == "hello\nworld\n"
    assert tools.consume_external_artifact_writes() == ["notes.md"]

    # Edit artifact text deliverable.
    edit_out, _ = _run_tool(tools, "edit", file_path=str(notes_path), old_string="world", new_string="steward")
    assert "steward" in edit_out and notes_path.read_text() == "hello\nsteward\n"
    assert tools.consume_external_artifact_writes() == ["notes.md"]

    # 2) Stage 16 MiB .glb and 16 MiB .mp4 plus a rendered PNG via Trunk bash using $STEWARD_ARTIFACT_DIR.
    cmd = (
        'python3 -c \'import os, pathlib, struct, zlib; '
        'd = pathlib.Path(os.environ["STEWARD_ARTIFACT_DIR"]); '
        '(d / "scene.glb").write_bytes(b"glTF\\x02\\x00\\x00\\x00" + b"\\x00" * (16 * 1024 * 1024)); '
        '(d / "render.mp4").write_bytes(b"\\x00\\x00\\x00\\x18ftypmp42" + b"\\x00" * (16 * 1024 * 1024)); '
        'print(d)\''
    )
    bash_out, _ = _run_tool(tools, "bash", command=cmd)
    assert "[exit code: 0]" in bash_out and str(art_dir) in bash_out
    changed = tools.consume_external_artifact_writes()
    assert set(changed) == {"render.mp4", "scene.glb"}

    # Capturing workspace adds 0 bytes to blobs.db and keeps tree_id identical!
    tree_after = snapshots.capture(store.db, ws)
    assert tree_after == tree_before
    assert blobs_path.stat().st_size == blobs_before

    # Workspace edit + undo: workspace rolls back, Off-Bonsai artifacts survive intact.
    (ws / "app.py").write_text("x = 2\n")
    tree_edited = snapshots.capture(store.db, ws)
    assert tree_edited != tree_before
    snapshots.materialize(store.db, tree_before, ws)
    assert (ws / "app.py").read_text() == "x = 1\n"
    assert (art_dir / "scene.glb").stat().st_size == 16 * 1024 * 1024 + 8
    assert (art_dir / "render.mp4").stat().st_size == 16 * 1024 * 1024 + 12
    assert notes_path.read_text() == "hello\nsteward\n"

    # 3) Read binary .glb metadata cleanly without loading 16 MiB into text lines.
    glb_sha = hashlib.sha256((art_dir / "scene.glb").read_bytes()).hexdigest()
    glb_text, glb_imgs = _run_tool(tools, "read", file_path=str(art_dir / "scene.glb"))
    assert glb_imgs == []
    assert glb_text == f"Binary artifact scene.glb: {16 * 1024 * 1024 + 8} bytes, sha256={glb_sha[:16]}..."

    # 4) Read UTF-8 text and rendered PNG media from STEWARD_ARTIFACT_DIR with provenance.
    notes_text, _ = _run_tool(tools, "read", file_path=str(notes_path))
    assert "1: hello" in notes_text and "2: steward" in notes_text

    png_bytes = _png(24, 16, (30, 140, 220))
    (art_dir / "preview.png").write_bytes(png_bytes)
    png_text, png_imgs = _run_tool(tools, "read", file_path=str(art_dir / "preview.png"))
    assert "PNG 24x16" in png_text and len(png_imgs) == 1
    assert png_imgs[0]["source_key"] == "artifact:preview.png"
    assert png_imgs[0]["source_sha256"] == hashlib.sha256(png_bytes).hexdigest()

    # Read-only session inspection of its own artifact_dir is allowed (reads yes, writes/bash env no).
    ro_tools = Tools(db=store.db, workspace=ws, policy=policy, permissions="read-only")
    ro_exec = Tools(db=store.db, workspace=ws, policy=policy, permissions="read-only-exec")
    assert "1: hello" in _run_tool(ro_tools, "read", file_path=str(notes_path))[0]
    assert "Binary artifact scene.glb:" in _run_tool(ro_tools, "read", file_path=str(art_dir / "scene.glb"))[0]
    ro_bash_inv = ro_exec.invocation("bash", {"command": "true"}, "ro-bash")
    assert artifacts.ARTIFACT_ENV not in ro_bash_inv.spec.env

    # Another session's artifact directory remains protected.
    other_err, _ = _run_tool(tools, "read", file_path=str(other_art / "secret.txt"))
    assert other_err.startswith("Error:") and "protected" in other_err


def test_artifact_dir_security_denials_symlinks_hardlinks_and_non_trunk(env_repo, tmp_path, monkeypatch):
    store, ws, store_root = env_repo
    art_dir = config.session_artifact_dir("sess-sec", root=store_root)
    artifacts.ensure_artifact_dir(art_dir)
    (art_dir / "ok.txt").write_text("safe\n")
    (art_dir / "ok.png").write_bytes(_png(16, 12))

    # Symlink file and symlink dir escapes inside STEWARD_ARTIFACT_DIR.
    outside = tmp_path / "outside.txt"
    outside.write_text("outside secret\n")
    (art_dir / "sym_file.txt").symlink_to(outside)
    (art_dir / "sym_img.png").symlink_to(ws / "app.py")
    (art_dir / "sym_dir").symlink_to(tmp_path, target_is_directory=True)

    # Hardlinked file inside STEWARD_ARTIFACT_DIR.
    hard_src = tmp_path / "hard_src.txt"
    hard_src.write_text("original\n")
    os.link(hard_src, art_dir / "hard.txt")

    tools = Tools(db=store.db, workspace=ws, artifact_dir=art_dir, env={artifacts.ARTIFACT_ENV: "/forged"})
    monkeypatch.setenv(artifacts.ARTIFACT_ENV, "/ambient-forged")

    for bad in (
        art_dir / "sym_file.txt",
        art_dir / "sym_img.png",
        art_dir / "sym_dir" / "outside.txt",
        art_dir / ".." / "outside.txt",
        art_dir / "sub" / ".." / ".." / "outside.txt",
    ):
        r_err, r_imgs = _run_tool(tools, "read", file_path=str(bad))
        assert r_err.startswith("Error:") and not r_imgs
        w_err, _ = _run_tool(tools, "write", file_path=str(bad), content="nope")
        assert w_err.startswith("Error:")

    # Multi-hardlink target rejected on write and edit without mutating original.
    hw_err, _ = _run_tool(tools, "write", file_path=str(art_dir / "hard.txt"), content="clobber")
    assert hw_err.startswith("Error:") and "hardlink" in hw_err.lower()
    he_err, _ = _run_tool(tools, "edit", file_path=str(art_dir / "hard.txt"), old_string="original", new_string="bad")
    assert he_err.startswith("Error:") and "hardlink" in he_err.lower()
    assert hard_src.read_text() == "original\n"

    # Non-trunk views (probe, review, recon, slice, writable=Write.TREE) cannot write or receive STEWARD_ARTIFACT_DIR.
    tree_only = Tools(db=store.db, workspace=ws, artifact_dir=art_dir, writable=Write.TREE)
    err_tree, _ = _run_tool(tree_only, "write", file_path=str(art_dir / "x.txt"), content="no")
    assert err_tree.startswith("Error:") and "writable Trunk only" in err_tree
    assert artifacts.ARTIFACT_ENV not in tree_only.invocation("bash", {"command": "true"}, "b1").spec.env

    for role in ("slice", "recon", "review", "probe"):
        with llm.causal_scope(role=role):
            w_err, _ = _run_tool(tools, "write", file_path=str(art_dir / f"{role}.txt"), content="no")
            assert w_err.startswith("Error:") and "writable Trunk only" in w_err
            assert artifacts.ARTIFACT_ENV not in tools.invocation("bash", {"command": "true"}, f"b-{role}").spec.env

    # STEWARD_PROBE (read_only_probe=True or role='probe') cannot read artifacts either.
    probe_tools = Tools(db=store.db, workspace=ws, artifact_dir=art_dir, read_only_probe=True)
    for target in (art_dir / "ok.txt", art_dir / "ok.png"):
        p_err, p_imgs = _run_tool(probe_tools, "read", file_path=str(target))
        assert p_err.startswith("Error:") and not p_imgs
    with llm.causal_scope(role="probe"):
        p_err, p_imgs = _run_tool(tools, "read", file_path=str(art_dir / "ok.txt"))
        assert p_err.startswith("Error:") and not p_imgs

    # Unbound Tools strips ambient STEWARD_ARTIFACT_DIR from bash.
    unbound = Tools(db=store.db, workspace=ws)
    assert artifacts.ARTIFACT_ENV not in unbound.invocation("bash", {"command": "true"}, "b-unbound").spec.env


def test_artifact_patch_and_large_non_log_binary(env_repo):
    store, ws, store_root = env_repo
    art_dir = config.session_artifact_dir("sess-patch", root=store_root)
    tools = Tools(db=store.db, workspace=ws, artifact_dir=art_dir)

    # Codex patch Add + Update + Delete inside STEWARD_ARTIFACT_DIR (lazy dir creation).
    manifest = art_dir / "sub" / "manifest.json"
    add_patch = f"*** Begin Patch\n*** Add File: {manifest}\n+{{\"v\": 1}}\n*** End Patch"
    assert tools.effect("edit", {"patch": add_patch}).writes == Write.EXTERNAL
    assert _run_tool(tools, "edit", patch=add_patch)[0].startswith("Success")
    assert manifest.read_text() == '{"v": 1}\n'
    assert tools.consume_external_artifact_writes() == ["sub/manifest.json"]

    del_patch = f"*** Begin Patch\n*** Delete File: {manifest}\n*** End Patch"
    assert _run_tool(tools, "edit", patch=del_patch)[0].startswith("Success")
    assert not manifest.exists()
    assert tools.consume_external_artifact_writes() == ["sub/manifest.json"]

    # Large (> 2 MiB) non-log binary (even without NUL bytes) returns metadata summary without loading into lines.
    blend = art_dir / "scene.blend"
    payload = b"BLENDER" + b"A" * (3 * 1024 * 1024)
    blend.write_bytes(payload)
    sha = hashlib.sha256(payload).hexdigest()
    out, imgs = _run_tool(tools, "read", file_path=str(blend))
    assert imgs == []
    assert out == f"Binary artifact scene.blend: {len(payload)} bytes, sha256={sha[:16]}..."


def test_large_hydrated_images_use_vision_token_budget_not_wire_base64(tmp_path):
    from types import SimpleNamespace
    from steward import context
    from steward.dag import Store, VerificationContract
    from steward.llm import Telemetry
    from steward.tools import Tools

    ws = tmp_path / "ws"
    ws.mkdir()
    with Store(tmp_path / "s.db") as store:
        branch_id = store.create_root(ws)
        tools = Tools(db=store.db, workspace=ws)
        contract = VerificationContract(None, ())
        telemetry = Telemetry()
        model = SimpleNamespace(
            hard_context_tokens=451_000,
            soft_fold_tokens=250_000,
            reasoning_mode="none",
            telemetry=telemetry,
        )
        store.append_user(branch_id, "Inspect 3D contact sheet")
        # Simulate step 1 text gauge (e.g. 5,000 tokens for 10,000 bytes)
        telemetry._gauge[branch_id] = (5_000, 10_000)
        # Append 3 hydrated-sized 1 MB Base64 PNG tool images (3 MB wire Base64 = 750K fake text tokens if unfixed!)
        big_b64 = "A" * 1_000_000
        imgs = [{"mime_type": "image/png", "data": big_b64} for _ in range(3)]
        store.append_node(branch_id, [{"role": "context", "content": "3D sheet", "tool_media": True, "images": imgs}])
        messages, _ = context.prepare_step_messages(store, branch_id, None, tools, contract, None)
        est = context.estimated_tokens(model, branch_id, messages)
        assert est < 30_000
        assert not context.preflight_fold(
            store, store.branch(branch_id), model, None, messages, contract=contract, tools=tools
        )


def test_bash_artifact_write_invalidates_prior_check_and_read_cache(env_repo, tmp_path):
    store, ws, store_root = env_repo
    art_dir = config.session_artifact_dir("sess-ledger", root=store_root)
    artifacts.ensure_artifact_dir(art_dir)
    notes = art_dir / "notes.txt"
    notes.write_text("line1\n" * 100)  # >= READ_DEDUP_MIN_BYTES (400B) so dedup would fire if stale.
    check_cmd = 'python3 -c "assert True"'
    tools = Tools(db=store.db, workspace=ws, spill_dir=tmp_path / "spill",
                  artifact_dir=art_dir, verification_commands=(check_cmd,))
    branch = store.create_root(ws)
    store.append_user(branch, "Verify, mutate artifact via bash, and try finishing")

    replies = [
        # Step 1: read artifact + run passing --check (no artifact mutation -> ordinary bash).
        ModelReply(tool_calls=[
            ToolCall("r1", "read", {"file_path": str(notes)}),
            ToolCall("c1", "bash", {"command": check_cmd}),
        ]),
        # Step 2: bash overwrites $STEWARD_ARTIFACT_DIR/render.mp4 and notes.txt -> invalidates --check + read cache.
        ModelReply(tool_calls=[
            ToolCall("b2", "bash", {"command": (
                'printf "v2" > "$STEWARD_ARTIFACT_DIR/render.mp4" && '
                'python3 -c \'import os, pathlib; pathlib.Path(os.environ["STEWARD_ARTIFACT_DIR"], "notes.txt")'
                '.write_text("line1\\n" * 100)\''
            )}),
        ]),
        # Step 3: re-reading notes.txt must NOT dedup against stale read; try claiming COMPLETE without re-running check.
        ModelReply(tool_calls=[ToolCall("r2", "read", {"file_path": str(notes)})]),
        ModelReply(text="All done without re-verifying."),
        ModelReply(text="Still done without re-verifying."),
    ]
    model = SimpleNamespace(complete=lambda *_a, **_kw: asyncio.sleep(0, result=replies.pop(0)))
    result = asyncio.run(loop.run_branch(store, branch, model, tools, BatchRunner(2)))
    assert result.state == "INCOMPLETE" and result.stop_reason == "unverified_complete_rejected"
    assert tools.consume_external_artifact_writes() == []

    msgs = [m for node in store.raw_chain(branch) for m in node["messages"] if m.get("role") == "tool"]
    by_id = {m["tool_call_id"]: m for m in msgs}
    # Ordinary bash (c1) is NOT marked Write.EXTERNAL; mutating bash (b2) IS marked Write.EXTERNAL with receipt barrier.
    assert "_steward_effect" not in by_id["c1"] and "external_write_after" not in by_id["c1"]
    assert by_id["b2"]["_steward_effect"]["writes"] & Write.EXTERNAL
    assert by_id["b2"]["external_write_after"] == 0
    assert str(art_dir / "render.mp4") in by_id["b2"]["_steward_effect"]["edited_paths"]
    assert str(art_dir / "render.mp4") in store.effects(branch).external_files_changed
    # Second read of notes.txt was NOT deduplicated because b2 cleared cached reads.
    assert not by_id["r2"]["content"].startswith("[Unchanged in context:")


def test_artifact_hardlink_read_symlink_parent_non_utf8_and_gemini_env(env_repo, tmp_path, monkeypatch):
    store, ws, store_root = env_repo
    art_dir = config.session_artifact_dir("sess-hard-read", root=store_root)
    artifacts.ensure_artifact_dir(art_dir)

    # Hardlink read rejection (Bug #7).
    src = tmp_path / "linked.txt"
    src.write_text("secret\n")
    os.link(src, art_dir / "hard.txt")
    tools = Tools(db=store.db, workspace=ws, spill_dir=tmp_path / "spill", artifact_dir=art_dir)
    err, _ = _run_tool(tools, "read", file_path=str(art_dir / "hard.txt"))
    assert err.startswith("Error:") and "hardlink" in err.lower()

    # Non-UTF-8 POSIX filename sorts cleanly in collect_deliverables (Bug #19).
    raw_name = os.fsdecode(b"bad\xffname.bin")
    (art_dir / raw_name).write_bytes(b"ok")
    items = artifacts.collect_deliverables(art_dir)
    assert any(item["name"] == raw_name for item in items)

    # Symlinked artifacts/ parent is rejected across ensure, snapshot, read, and write (Bug #6).
    evil_target = tmp_path / "evil_target"
    (evil_target / "s-sym").mkdir(parents=True)
    (evil_target / "s-sym" / "leak.txt").write_text("leaked\n")
    sym_store = tmp_path / "sym_store"
    sym_store.mkdir()
    (sym_store / "artifacts").symlink_to(evil_target, target_is_directory=True)
    sym_art = config.session_artifact_dir("sym", root=sym_store)
    with pytest.raises(PermissionError, match="symlink"):
        artifacts.ensure_artifact_dir(sym_art)
    with pytest.raises(PermissionError, match="symlink"):
        artifacts.snapshot_artifacts(sym_art)
    sym_tools = Tools(db=store.db, workspace=ws, spill_dir=tmp_path / "spill", artifact_dir=sym_art)
    r_err, _ = _run_tool(sym_tools, "read", file_path=str(sym_art / "leak.txt"))
    w_err, _ = _run_tool(sym_tools, "write", file_path=str(sym_art / "new.txt"), content="x")
    assert r_err.startswith("Error:") and "symlink" in r_err.lower()
    assert w_err.startswith("Error:") and "symlink" in w_err.lower()

    # GEMINI_API_KEY and GOOGLE_API_KEY are stripped from subprocess_env and bash (Bug #8).
    monkeypatch.setenv("GEMINI_API_KEY", "secret-gemini")
    monkeypatch.setenv("GOOGLE_API_KEY", "secret-google")
    env = tools.subprocess_env()
    assert "GEMINI_API_KEY" not in env and "GOOGLE_API_KEY" not in env
    bash_inv = tools.invocation("bash", {"command": "true"}, "env-check")
    assert "GEMINI_API_KEY" not in bash_inv.spec.env and "GOOGLE_API_KEY" not in bash_inv.spec.env
