"""OAuth contracts over local HTTP, with no external credentials or services."""
import asyncio
import base64
import hashlib
import json
import multiprocessing
import os
import socket
import stat
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from email.message import Message
from io import BytesIO
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.error import HTTPError
from urllib.parse import parse_qs, urlencode, urlsplit
from urllib.request import HTTPSHandler, ProxyHandler, build_opener
from urllib.response import addinfourl

import pytest

from agent_runtime.batch import BatchRunner
from steward import Tools, acp, auth, config, session, snapshots
from steward.llm import ModelHTTPError, OpenAIStreamClient, Telemetry


@pytest.fixture(autouse=True)
def home(tmp_path, monkeypatch):
    monkeypatch.setenv("STEWARD_HOME", str(tmp_path / "steward"))
    for key in ("STEWARD_API_KEY", "OPENAI_API_KEY", "STEWARD_BASE_URL", "OPENAI_BASE_URL",
                "STEWARD_MODEL", "OPENAI_MODEL"):
        monkeypatch.delenv(key, raising=False)


def query(url):
    return {k: v[0] for k, v in parse_qs(urlsplit(url).query).items()}


@pytest.mark.parametrize('mode', [0o600, 0o400, 0o640, 0o644, 0o700])
def test_vault_read_verifies_without_repairing_permissions(tmp_path, monkeypatch, mode):
    path = tmp_path / 'vault.json'
    path.write_text(json.dumps({'schema': auth.AUTH_SCHEMA, 'entries': {}}))
    path.chmod(mode)
    flags_seen = []
    open_file = os.open

    def open_read_only(path, flags, *args):
        flags_seen.append(flags)
        return open_file(path, flags, *args)

    monkeypatch.setattr(os, 'open', open_read_only)
    monkeypatch.setattr(os, 'fchmod', lambda *a: pytest.fail('vault read attempted permission repair'))
    if mode in (0o600, 0o400):
        assert auth._read_vault(path) == {}
    else:
        with pytest.raises(auth.AuthError, match='permissions must be private'):
            auth._read_vault(path)
    assert flags_seen and all(flags & os.O_ACCMODE == os.O_RDONLY for flags in flags_seen)
    assert stat.S_IMODE(path.stat().st_mode) == mode


def test_vault_read_rejects_non_regular_file(tmp_path):
    with pytest.raises(auth.AuthError, match='regular files'):
        auth._read_vault(tmp_path)


class OAuthServer(ThreadingHTTPServer):
    def __init__(self):
        super().__init__(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server_port}"
        self.resource = self.url + "/mcp"
        self.issuer = self.url + "/tenant"
        self.metadata = {"issuer": self.issuer, "code_challenge_methods_supported": ["S256"],
                         **{f"{name}_endpoint": self.url + path for name, path in (
                             ("authorization", "/authorize"), ("token", "/token"),
                             ("registration", "/register"), ("revocation", "/revoke"),
                             ("device_authorization", "/device"))}}
        self.discovery = {"/prm", "/.well-known/oauth-protected-resource/mcp"}
        self.server_discovery = "/.well-known/oauth-authorization-server/tenant"
        self.calls = []
        self.poll_errors = []
        self.refresh_error = None
        self.reject_model = False
        self.resource_override = None
        self.auth_query = {}

    def requests(self, path):
        return [(body, header) for target, body, header in self.calls if target == path]


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def send(self, status, body=None, **headers):
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        for name, value in headers.items():
            self.send_header(name.replace("_", "-"), value)
        self.end_headers()
        if body is not None:
            self.wfile.write(json.dumps(body).encode())

    def do_GET(self):
        srv = self.server
        path = urlsplit(self.path).path
        srv.calls.append((path, None, self.headers.get("Authorization")))
        if path == "/mcp":
            self.send(401, WWW_Authenticate=f'Basic realm="mcp", Bearer scope="use read", '
                      f'resource_metadata="{srv.url}/prm"')
        elif path in srv.discovery:
            self.send(200, {"resource": srv.resource_override or srv.resource, "authorization_servers": [srv.issuer]})
        elif path == srv.server_discovery:
            self.send(200, srv.metadata)
        elif path == "/redirect":
            self.send(302, Location="http://127.0.0.1:1/private")
        else:
            self.send(404)

    def do_POST(self):
        srv = self.server
        path = urlsplit(self.path).path
        raw = self.rfile.read(int(self.headers["Content-Length"]))
        body = json.loads(raw) if self.headers.get("Content-Type") == "application/json" else query("?" + raw.decode())
        header = self.headers.get("Authorization")
        srv.calls.append((path, body, header))
        if path == "/register":
            self.send(201, {"client_id": "registered-client", "token_endpoint_auth_method": "none"})
        elif path == "/token":
            grant = body.get("grant_type")
            if grant == "authorization_code":
                challenge = base64.urlsafe_b64encode(hashlib.sha256(body["code_verifier"].encode()).digest())
                expected = srv.auth_query
                if (challenge.rstrip(b"=").decode() != expected.get("code_challenge") or body["code"] != "code"
                        or any(body.get(k) != expected.get(k) for k in ("resource", "client_id", "redirect_uri"))):
                    self.send(400, {"error": "invalid_grant"})
                    return
            elif grant == "refresh_token":
                time.sleep(0.06)  # Give overlapping workers time to contend on the vault lock.
                if srv.refresh_error or body["refresh_token"] != "refresh-1":
                    self.send(400, {"error": srv.refresh_error or "invalid_grant"})
                    return
                self.send(200, {"access_token": "access-2", "refresh_token": "refresh-2", "expires_in": 3600})
                return
            elif srv.poll_errors:
                self.send(400, {"error": srv.poll_errors.pop(0)})
                return
            self.send(200, {"access_token": "access-1", "refresh_token": "refresh-1", "expires_in": 3600})
        elif path == "/device":
            self.send(200, {"device_code": "device", "user_code": "TEST-CODE", "expires_in": 60, "interval": 2,
                            "verification_uri": srv.url + "/verify", "verification_uri_complete": srv.url + "/verify?user=TEST"})
        elif path == "/revoke":
            self.send(200)
        elif path == "/v1/chat/completions":
            if srv.reject_model or header == "Bearer access-1":
                self.send(401, {"error": {"message": "unauthorized"}})
            else:
                self.send(200, {"choices": [{"message": {"content": "ok"}}]})
        else:
            self.send(404)


@pytest.fixture
def server():
    with OAuthServer() as server:
        thread = threading.Thread(target=server.serve_forever, args=(0.02,))
        thread.start()
        try:
            yield server
        finally:
            server.shutdown()
            thread.join()


def callback(server, url, *, state=None):
    server.auth_query = params = query(url)
    return params["redirect_uri"] + "?" + urlencode({"code": "code", "state": params["state"] if state is None else state})


def test_mcp_discovery_registration_and_pkce(server, monkeypatch):
    monkeypatch.setenv("http_proxy", "http://127.0.0.1:1")
    monkeypatch.setenv("no_proxy", "")
    monkeypatch.setattr(auth, "is_headless_env", lambda: False)
    path = config.save_config({"profiles": {}, "mcp_servers": {"test": {"url": server.resource}}})
    original = path.read_bytes()
    opener = build_opener(ProxyHandler({}))

    def open_browser(url):
        with pytest.raises(HTTPError) as error:
            opener.open(callback(server, url, state="wrong"), timeout=1)
        with error.value as response:
            assert response.code == 400 and b"state mismatch" in response.read()
        with opener.open(callback(server, url), timeout=1) as response:
            assert response.status == 200
        return True

    key = auth.mcp_key("test")
    entry = auth.login_oauth(key, server.resource, open_browser_fn=open_browser, print_fn=lambda _: None)
    assert [path for path, *_ in server.calls] == ["/mcp", "/prm", server.server_discovery, "/register", "/token"]
    registration, _ = server.requests("/register")[0]
    assert registration["redirect_uris"] == [server.auth_query["redirect_uri"]]
    assert registration["token_endpoint_auth_method"] == "none"
    assert server.auth_query["response_type"] == "code"
    assert server.auth_query["code_challenge_method"] == "S256"
    assert server.auth_query["resource"] == server.resource and server.auth_query["scope"] == "use read"
    assert entry["expires_at"] > time.time() and auth.auth_status(key) == "authenticated"
    for file in (config.auth_path(), config.auth_lock_path()):
        assert stat.S_IMODE(file.stat().st_mode) == 0o600
    vault = json.loads(config.auth_path().read_text())
    assert vault == {"schema": auth.AUTH_SCHEMA, "entries": {key: entry}}
    assert path.read_bytes() == original and b"access-1" not in original and b"refresh-1" not in original

    urls = []
    auth.login_oauth(key, server.resource, no_browser=True, print_fn=urls.append,
                     input_fn=lambda _: callback(server, urls[-1]))
    assert len(server.requests("/register")) == 1  # RFC 8252 loopback ports may change.
    assert auth.logout(key) == {"removed": True, "revoked": True}
    assert server.requests("/revoke")[0][0]["token"] == "refresh-1"
    assert auth.get_entry(key) is None and auth.auth_status(key) == "none"


def test_discovery_fallbacks_and_validation(server):
    server.discovery = {"/.well-known/oauth-protected-resource"}
    assert auth.discover_protected_resource(server.resource, www_authenticate=f'Bearer resource_metadata="{server.url}/prm"')
    assert [path for path, *_ in server.calls] == ["/prm", "/.well-known/oauth-protected-resource/mcp",
                                                   "/.well-known/oauth-protected-resource"]
    server.resource_override = server.url + "/other"
    with pytest.raises(auth.AuthError, match="resource mismatch"):
        auth.discover_protected_resource(server.resource)
    server.server_discovery = "/tenant/.well-known/openid-configuration"
    assert auth.discover_authorization_server(server.issuer, allow_private_target=True) == server.metadata
    server.metadata["issuer"] += "/other"
    with pytest.raises(auth.AuthError, match="issuer mismatch"):
        auth.discover_authorization_server(server.issuer, allow_private_target=True)
    server.metadata["issuer"] = server.issuer
    server.metadata["code_challenge_methods_supported"] = ["plain"]
    with pytest.raises(auth.AuthError, match="S256"):
        auth.discover_authorization_server(server.issuer, allow_private_target=True)


def test_headless_profile_and_device_code(server):
    key = auth.profile_key("gateway")
    metadata = {"issuer": server.issuer, "resource": server.resource, "client_id": server.url + "/client.json",
                "credential_key": key}
    urls = []
    args = {"oauth": metadata, "no_browser": True, "print_fn": urls.append}
    with pytest.raises(auth.AuthError, match="state mismatch"):
        auth.login_oauth("unused", **args, input_fn=lambda _: callback(server, urls[-1], state="wrong"))
    assert not server.requests("/token") and auth.get_entry(key) is None
    entry = auth.login_oauth("unused", **args, input_fn=lambda _: callback(server, urls[-1]))
    assert not server.requests("/register") and entry["client_id"] == metadata["client_id"]

    server.poll_errors = ["authorization_pending", "slow_down"]
    sleeps, messages = [], []
    entry = auth.login_oauth(key, oauth=metadata, device_code=True, sleep_fn=sleeps.append, print_fn=messages.append)
    assert sleeps == [2, 2, 7]
    assert messages == [f"Open {server.url}/verify?user=TEST and enter code TEST-CODE"]
    assert entry["access_token"] == "access-1"
    assert all(body["resource"] == server.resource for body, _ in server.requests("/token"))


def test_headless_accepts_listener_callback(server):
    def print_url(url):
        with build_opener(ProxyHandler({})).open(callback(server, url), timeout=1) as response:
            assert response.status == 200

    def not_a_tty(_):
        raise EOFError

    tokens = auth.authorize_interactive(server.metadata, resource=server.resource, client_id="public",
                                        no_browser=True, print_fn=print_url, input_fn=not_a_tty)
    assert tokens["access_token"] == "access-1"


def seed(server, key, *, expires=3600, resource=None):
    auth.set_entry(key, {"access_token": "access-1", "refresh_token": "refresh-1", "client_id": "public",
                         "resource": resource or server.resource, "token_endpoint": server.url + "/token",
                         "expires_at": time.time() + expires})


@pytest.mark.parametrize("force", [False, True])
def test_single_flight(server, force):
    key = auth.mcp_key("test")
    seed(server, key, expires=3600 if force else -1)
    barrier = threading.Barrier(8, timeout=2)

    def resolve(_):
        barrier.wait()
        return auth.get_access_token(key, resource=server.resource, force_refresh=force)

    with ThreadPoolExecutor(8) as pool:
        assert list(pool.map(resolve, range(8))) == ["access-2"] * 8
    assert len(server.requests("/token")) == 1
    assert auth.get_entry(key)["refresh_token"] == "refresh-2"
    with pytest.raises(auth.AuthRequiredError, match="different resource"):
        auth.get_access_token(key, resource=server.url + "/wrong")


def test_rejected_refresh_cannot_be_replayed(server):
    key = auth.mcp_key("test")
    seed(server, key, expires=-1)
    server.refresh_error = "invalid_grant"
    for _ in range(2):
        with pytest.raises(auth.AuthRequiredError):
            auth.get_access_token(key)
    assert auth.auth_status(key) == "expired" and len(server.requests("/token")) == 1


def test_provider_reuses_the_replacement_for_a_rejected_generation(server):
    key = auth.profile_key("default")
    seed(server, key)
    provider = auth.profile_bearer_provider({"profile": "default", "oauth": {"resource": server.resource}})
    assert provider(False) == "access-1"
    assert auth.get_access_token(key, force_refresh=True) == "access-2"
    assert provider(True) == "access-2" and len(server.requests("/token")) == 1


def _process_token(key, resource, barrier, results):
    barrier.wait(timeout=3)
    results.put(auth.get_access_token(key, resource=resource, force_refresh=True))


def test_single_flight_across_processes(server):
    key = auth.mcp_key("process")
    seed(server, key)
    ctx = multiprocessing.get_context("spawn")
    with closing(ctx.Queue()) as results:
        barrier = ctx.Barrier(2)
        workers = [ctx.Process(target=_process_token, args=(key, server.resource, barrier, results)) for _ in range(2)]
        for worker in workers:
            worker.start()
        try:
            assert [results.get(timeout=4) for _ in workers] == ["access-2"] * 2
        finally:
            for worker in workers:
                worker.join(timeout=1)
                if worker.is_alive():
                    worker.terminate()
                    worker.join()
                worker.close()
    assert len(server.requests("/token")) == 1 and auth.get_entry(key)["refresh_token"] == "refresh-2"


def test_url_and_challenge_security(server, monkeypatch):
    assert auth.parse_www_authenticate(r'Basic realm="a,b", Bearer scope = "read write", '
                                       r'error_description="a \"quote\", with slash \\ and comma", '
                                       r'error=invalid_token, Basic realm="ignored"') == {
        "scope": "read write", "error_description": 'a "quote", with slash \\ and comma', "error": "invalid_token"}
    assert auth.canonical_resource_uri("HTTPS://EXAMPLE.org:443/Path?q=A#fragment") == "https://example.org/Path?q=A"
    assert auth.canonical_resource_uri("http://[::1]:80/mcp") == "http://[::1]/mcp"
    assert all(auth.is_loopback_host(host) for host in ("LOCALHOST", "127.8.3.1", "::1"))
    for url in ("http://example.org", "https://example.org#", "https://u@example.org",
                "https://127.0.0.1", "https://[fd00::1]", "https://10.0.0.1", "https://169.254.1.2",
                "https://0.0.0.0", "https://224.1.2.3", "https://[::ffff:192.168.1.1]", "https://240.0.0.1"):
        with pytest.raises(auth.AuthError):
            auth.validate_oauth_url(url)
    assert auth.validate_oauth_url(server.url, allow_private_target=True) == server.url
    with pytest.raises(auth.AuthError):
        auth.validate_oauth_url(server.url, allow_loopback=False, allow_private_target=True)
    monkeypatch.setattr(socket, "getaddrinfo", lambda *a, **kw: [(0, 0, 0, "", ("192.168.0.1", 443))])
    with pytest.raises(auth.AuthError, match="non-public"):
        auth.validate_oauth_url("https://internal.example")
    with pytest.raises(auth.AuthError, match="non-public"):
        auth.discover_protected_resource("https://8.8.8.8/mcp",
                                         www_authenticate='Bearer resource_metadata="https://10.1.2.3/info"')

    def missing(*args, **kwargs):
        raise socket.gaierror(socket.EAI_NONAME, "not found")

    monkeypatch.setattr(socket, "getaddrinfo", missing)
    assert auth.validate_oauth_url("https://unresolvable.example") == "https://unresolvable.example"


def test_redirect_refused(server, monkeypatch):
    with pytest.raises(auth.AuthError, match="redirect refused"):
        auth.discover_protected_resource(server.resource,
                                         www_authenticate=f'Bearer resource_metadata="{server.url}/redirect"')
    assert len(server.calls) == 1
    # Exercise the real urllib redirect dispatch with an HTTPS source and no test certificates.
    def https_redirect(self, request):
        headers = Message()
        headers["Location"] = server.url + "/prm"
        response = addinfourl(BytesIO(), headers, request.full_url, 302)
        response.msg = "Found"
        return response

    monkeypatch.setattr(HTTPSHandler, "https_open", https_redirect)
    with pytest.raises(auth.AuthError, match="redirect refused"):
        auth.discover_protected_resource("https://8.8.8.8/mcp")
    assert len(server.calls) == 1


def test_private_discovered_endpoint_refused(monkeypatch):
    def https_metadata(self, request):
        body = json.dumps({"issuer": "https://8.8.8.8", "token_endpoint": "https://192.168.1.2/token"})
        response = addinfourl(BytesIO(body.encode()), Message(), request.full_url, 200)
        response.msg = "OK"
        return response

    monkeypatch.setattr(HTTPSHandler, "https_open", https_metadata)
    with pytest.raises(auth.AuthError, match="non-public"):
        auth.discover_authorization_server("https://8.8.8.8")


def test_static_config_validation():
    cfg = {"profiles": {"default": {"oauth": {"issuer": "https://auth.example", "scopes": ["read"]}}},
           "mcp_servers": {"srv": {"url": "https://mcp.example"}}}
    path = config.save_config(cfg)
    assert config.load_config()["mcp_servers"] == cfg["mcp_servers"]
    resolved = config.resolve_profile(cfg)
    resolved["oauth"]["scopes"].append("write")
    assert cfg["profiles"]["default"]["oauth"]["scopes"] == ["read"]
    original = path.read_bytes()
    for bad in ({"access_token": "secret"}, {"mcp_servers": {"srv": {"refresh_token": "secret"}}},
                {"mcp_servers": []}, {"profiles": {"default": {"oauth": {"bogus": "no"}}}},
                {"profiles": {"default": {"oauth": {"scopes": "read"}}}}):
        with pytest.raises(ValueError):
            config.save_config({**cfg, **bad})
        assert path.read_bytes() == original
    path.write_text(json.dumps({**cfg, "id_token": "not-config"}))
    with pytest.raises(ValueError, match="auth.json"):
        config.load_config()
    assert config._sanitize({"oauth": {k: "secret" for k in ("access_token", "refresh_token", "id_token", "client_secret")}}) == {"oauth": {}}


def test_vault_protected_from_file_tools_and_snapshots(tmp_path):
    class DB:
        def request(self, method):
            assert method == "database_files"
            return {"files": []}

    auth.set_entry("test", {"access_token": "confidential"})
    protected = {config.auth_path(), config.auth_lock_path()}
    assert protected <= set(config.sensitive_paths())
    assert protected <= snapshots.sensitive_in_workspace(tmp_path)
    assert {config.auth_path(config._private_state_dir()), config.auth_lock_path(config._private_state_dir())} <= set(config.sensitive_paths())
    tools = Tools(db=DB(), workspace=tmp_path, spill_dir=tmp_path / "spill")
    for path in protected:
        for name, args in (("read", {"file_path": str(path)}), ("glob", {"path": str(path)}),
                           ("grep", {"path": str(path), "pattern": "."})):
            invocation = tools.invocation(name, args, "test")
            report = asyncio.run(BatchRunner(1).run([invocation.spec]))
            assert "protected" in invocation.finish(report.records[0])


@pytest.mark.parametrize("target", [config.auth_path, config.auth_lock_path])
def test_vault_refuses_symlinks(target, tmp_path):
    outside = tmp_path / "outside"
    outside.write_text("keep")
    path = target()
    path.symlink_to(outside)
    for action in (lambda: auth.get_entry("key"), lambda: auth.set_entry("key", {}), lambda: auth.delete_entry("key")):
        with pytest.raises(auth.AuthError):
            action()
    assert path.is_symlink() and outside.read_text() == "keep"


def test_model_gateway_vault_bearer_and_static_precedence(server, monkeypatch):
    base = server.url + "/v1"
    key = auth.profile_key("default")
    seed(server, key, resource=base)
    cfg = {"profiles": {"default": {"base_url": base, "model": "mock", "oauth": {"resource": base}}}}
    with closing(session.make_model(config.resolve_profile(cfg), Telemetry())) as model:
        assert asyncio.run(model.complete([])).text == "ok"
    assert [header for _, header in server.requests("/v1/chat/completions")] == ["Bearer access-1", "Bearer access-2"]
    assert len(server.requests("/token")) == 1
    monkeypatch.setenv("OPENAI_API_KEY", "static")
    resolved = config.resolve_profile(cfg)
    assert auth.profile_bearer_provider(resolved) is None
    with closing(session.make_model(resolved, Telemetry())) as model:
        assert asyncio.run(model.complete([])).text == "ok"
    assert server.requests("/v1/chat/completions")[-1][1] == "Bearer static"
    assert len(server.requests("/token")) == 1


def test_model_only_retries_401_once(server):
    server.reject_model = True
    calls = []

    def provider(refresh):
        calls.append(refresh)
        return "fresh" if refresh else "stale"

    with closing(OpenAIStreamClient(server.url + "/v1", "mock", auth_provider=provider)) as model:
        with pytest.raises(ModelHTTPError) as error:
            asyncio.run(model.complete([]))
        assert error.value.status == 401
    assert calls == [False, True]
    assert [header for _, header in server.requests("/v1/chat/completions")] == ["Bearer stale", "Bearer fresh"]


def test_acp_switch_replaces_oauth_slot(server, tmp_path):
    from types import SimpleNamespace

    base = server.url + "/v1"
    cfg = {"profiles": {"default": {"base_url": base, "model": "first"},
                        "other": {"base_url": base, "model": "second", "oauth": {"resource": base}}}}
    config.save_config(cfg)
    seed(server, auth.profile_key("other"), resource=base)
    current = acp._Session(None, tmp_path, {"session_id": "test", "branch_id": "test"}, tmp_path,
                           config.resolve_profile(cfg), "first", (), None)
    gateway = SimpleNamespace(args=SimpleNamespace(max_tokens=None, effort=None))
    acp._Server._switch_model(gateway, current, "other/second")
    with closing(current.model(main=True)) as model:
        assert model._headers()["Authorization"] == "Bearer access-1"
    acp._Server._switch_model(gateway, current, "default/first")
    with closing(current.model(main=True)) as model:
        assert model.auth_provider is None
