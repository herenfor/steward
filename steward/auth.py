"""Open OAuth discovery, authorization and the local credential vault."""
from __future__ import annotations

import base64
import fcntl
import hashlib
import hmac
import ipaddress
import json
import math
import os
import re
import secrets
import socket
import stat
import sys
import threading
import time
import webbrowser
from collections.abc import Callable
from contextlib import contextmanager
from http.client import HTTPException
from http.server import BaseHTTPRequestHandler, HTTPServer
from queue import Empty, Queue
from select import select
from urllib.error import HTTPError
from urllib.parse import parse_qs, parse_qsl, quote_plus, urlencode, urlsplit, urlunsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

from . import config

AUTH_SCHEMA = "steward.auth.v1"
_ENDPOINTS = {"authorization_endpoint", "token_endpoint", "registration_endpoint",
              "revocation_endpoint", "device_authorization_endpoint"}
_OAUTH_FIELDS = _ENDPOINTS | {"issuer", "client_id", "scopes", "resource", "credential_key"}
_OAUTH_ERRORS = {"invalid_grant", "authorization_pending", "slow_down", "expired_token", "access_denied"}


class AuthError(RuntimeError):
    """OAuth protocol, transport or vault failure."""


class AuthRequiredError(AuthError):
    """The stored credential needs a new login."""


def mcp_key(name: str) -> str:
    return f"mcp:{name}"


def profile_key(name: str) -> str:
    return f"profile:{name}"


@contextmanager
def _vault():
    try:
        root = config.state_dir()
        path = config.auth_path(root)
        fd = os.open(config.auth_lock_path(root), os.O_CREAT | os.O_RDWR | os.O_CLOEXEC | os.O_NOFOLLOW, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            _private_file(fd, repair=True)
            yield path, _read_vault(path)
        finally:
            os.close(fd)
    except OSError:
        raise AuthError("cannot access OAuth vault or lock") from None


def _private_file(fd, *, repair=False):
    mode = os.fstat(fd).st_mode
    if not stat.S_ISREG(mode):
        raise AuthError("OAuth vault and lock must be regular files")
    if repair and stat.S_IMODE(mode) != 0o600:
        os.fchmod(fd, 0o600)
    elif stat.S_IMODE(mode) & ~0o600:
        raise AuthError("OAuth vault permissions must be private (0600 or 0400)")


def _read_vault(path) -> dict:
    try:
        fd = os.open(path, os.O_RDONLY | os.O_CLOEXEC | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError:
        return {}
    try:
        _private_file(fd)
    except BaseException:
        os.close(fd)
        raise
    with os.fdopen(fd, encoding="utf-8") as stream:
        try:
            data = json.load(stream)
        except ValueError:
            raise AuthError("invalid OAuth vault JSON") from None
    if (not isinstance(data, dict) or data.get("schema") != AUTH_SCHEMA
            or not isinstance(data.get("entries"), dict)
            or any(not isinstance(entry, dict) for entry in data["entries"].values())):
        raise AuthError("invalid OAuth vault schema")
    return data["entries"]


def _save_vault(path, entries: dict) -> None:
    # Keep the atomic writer's transient files inside a protected directory too.
    staging = path.parent / "auth.tmp"
    staging.mkdir(mode=0o700, exist_ok=True)
    if not stat.S_ISDIR(staging.lstat().st_mode):
        raise AuthError("unsafe OAuth vault staging directory")
    staging.chmod(0o700)
    config._atomic_write(path, json.dumps({"schema": AUTH_SCHEMA, "entries": entries}) + "\n",
                         0o600, temp_dir=staging)


def get_entry(key: str) -> dict | None:
    with _vault() as (_, entries):
        return entries.get(key)


def set_entry(key: str, entry: dict) -> None:
    if not isinstance(entry, dict):
        raise AuthError("OAuth vault entry must be an object")
    with _vault() as (path, entries):
        entries[key] = entry
        _save_vault(path, entries)


def delete_entry(key: str) -> None:
    with _vault() as (path, entries):
        if entries.pop(key, None) is not None:
            _save_vault(path, entries)


def _usable(entry: dict, skew: float = 0) -> bool:
    expires = entry.get("expires_at")
    return bool(entry.get("access_token")) and (
        expires is None or (type(expires) in (int, float) and expires > time.time() + skew))


def auth_status(key: str, *, resource: str | None = None) -> str:
    try:
        entry = _bound_entry(get_entry(key), resource)
    except AuthRequiredError:
        return "none"
    if not entry or not (entry.get("access_token") or entry.get("refresh_token")):
        return "none"
    return "authenticated" if _usable(entry) else "expired"


def _ip(host: str):
    try:
        address = ipaddress.ip_address(host)
        return getattr(address, "ipv4_mapped", None) or address
    except ValueError:
        return None


def is_loopback_host(host: str) -> bool:
    address = _ip(host)
    return host.lower().rstrip(".") == "localhost" or bool(address and address.is_loopback)


def _is_local(url: str | None) -> bool:
    return bool(url and is_loopback_host(_url(url).hostname))


def _url(url: str):
    if (not isinstance(url, str) or re.search(r"[\x00-\x20\x7f\\]", url)):
        raise AuthError("invalid OAuth URL")
    try:
        parts = urlsplit(url)
        if (parts.scheme not in {"http", "https"} or not parts.hostname
                or not re.fullmatch(r"(?:\[[0-9a-fA-F:.]+\]|[a-zA-Z0-9_.-]+)(?::[0-9]+)?", parts.netloc)
                or parts.port == 0):
            raise ValueError
    except ValueError:
        raise AuthError("OAuth URL must be absolute HTTP(S) without userinfo") from None
    return parts


def canonical_resource_uri(url: str) -> str:
    parts = _url(url)
    host = parts.hostname
    netloc = f"[{host}]" if ":" in host else host
    if parts.port is not None and parts.port != {"http": 80, "https": 443}[parts.scheme]:
        netloc += f":{parts.port}"
    return urlunsplit((parts.scheme, netloc, parts.path, parts.query, ""))


def _transport_url(url: str, allow_loopback: bool = True):
    parts = _url(url)
    loopback = is_loopback_host(parts.hostname)
    if "#" in url or (loopback and not allow_loopback) or (parts.scheme != "https" and not loopback):
        raise AuthError("OAuth URL requires HTTPS (except allowed loopback HTTP) and no fragment")
    return parts


def validate_oauth_url(url: str, *, allow_loopback: bool = True, allow_private_target: bool = False) -> str:
    parts = _transport_url(url, allow_loopback)
    loopback = is_loopback_host(parts.hostname)
    if not allow_private_target or not allow_loopback or loopback:
        host = parts.hostname
        if loopback and not allow_private_target:
            raise AuthError("OAuth URL targets a disallowed loopback address")
        address = _ip(host)
        if address is not None:
            addresses = [address]
        else:
            try:
                addresses = [_ip(a[4][0]) for a in socket.getaddrinfo(host, parts.port, type=socket.SOCK_STREAM)]
            except OSError:
                addresses = []  # Ordinary DNS failures are reported by the transport.
        if any(ip is not None and ((loopback and not ip.is_loopback) or (not allow_loopback and ip.is_loopback) or
               (not allow_private_target and (not ip.is_global or ip.is_multicast or ip.is_reserved
                                               or getattr(ip, "is_site_local", False)))) for ip in addresses):
            raise AuthError("OAuth URL targets a non-public address")
    return url


def _declarative_metadata(value) -> dict:
    if not isinstance(value, dict):
        raise AuthError("must be a JSON object")
    if value.keys() - _OAUTH_FIELDS:
        raise AuthError("contains unsupported fields; only declarative metadata is allowed")
    copy = dict(value)
    for field, item in value.items():
        if field == "scopes":
            if not isinstance(item, list) or any(not isinstance(s, str) or s.split() != [s] for s in item):
                raise AuthError("scopes must be a list of non-empty scope strings")
            copy[field] = list(item)
        elif not isinstance(item, str) or not item.strip():
            raise AuthError(f"{field} must be a non-empty string")
        elif field in _ENDPOINTS or field in {"issuer", "resource"} or (field == "client_id" and "://" in item):
            _transport_url(item)
            if field == "issuer" and "?" in item:
                raise AuthError("OAuth issuer must not contain a query")
    return copy


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class _OAuthHTTPError(AuthError):
    def __init__(self, status, error=None):
        self.status = status
        self.error = error if isinstance(error, str) and error in _OAUTH_ERRORS else None
        super().__init__(f"OAuth HTTP {status}" + (f": {self.error}" if self.error else ""))


class _OAuthResponseError(AuthError):
    pass


def _request(url, *, timeout, allow_private_target, form=None, document=None, headers=None, probe=False, empty=False):
    validate_oauth_url(url, allow_private_target=allow_private_target)
    headers = {"Accept": "application/json", **(headers or {})}
    body = None
    if form is not None:
        headers["Content-Type"] = "application/x-www-form-urlencoded"
        body = urlencode(form).encode()
    elif document is not None:
        headers["Content-Type"] = "application/json"
        body = json.dumps(document).encode()
    loopback = is_loopback_host(urlsplit(url).hostname)
    opener = build_opener(ProxyHandler({}) if loopback else ProxyHandler(), _NoRedirect())
    try:
        with opener.open(Request(url, body, headers), timeout=timeout) as response:
            if probe or empty:
                return None
            raw = response.read(1_048_577)
            if len(raw) > 1_048_576:
                raise _OAuthResponseError("OAuth response too large")
            data = json.loads(raw)
            if not isinstance(data, dict):
                raise ValueError
            return data
    except HTTPError as exc:
        with exc:
            if 300 <= exc.code < 400:
                raise AuthError("OAuth HTTP redirect refused") from None
            if probe:
                return ", ".join(exc.headers.get_all("WWW-Authenticate", [])) if exc.code == 401 else None
            try:
                data = json.loads(exc.read(4096))
            except (OSError, ValueError, HTTPException):
                data = None
            raise _OAuthHTTPError(exc.code, data.get("error") if isinstance(data, dict) else None) from None
    except (OSError, HTTPException):
        raise _OAuthResponseError("OAuth transport failed") from None
    except ValueError:
        raise _OAuthResponseError("invalid OAuth JSON response") from None


_TOKEN = r"[!#$%&'*+.^_`|~\w-]+"
_QUOTED = r'"(?:[^"\\]|\\.)*"'
_AUTH_PARAM = re.compile(rf"({_TOKEN})\s*=\s*({_QUOTED}|{_TOKEN})", re.ASCII)
_CHALLENGE = re.compile(rf"({_TOKEN})(?:\s+(.+))?", re.ASCII)
_AUTH_PART = re.compile(rf'(?:[^",]+|{_QUOTED})+')


def parse_www_authenticate(header: str) -> dict[str, str]:
    fields = {"resource_metadata", "scope", "error", "error_description"}
    result = {}
    bearer = False
    for part in _AUTH_PART.findall(header):
        part = part.strip()
        match = _AUTH_PARAM.fullmatch(part)
        if not match:
            challenge = _CHALLENGE.fullmatch(part)
            if not challenge:
                continue
            if bearer and result:
                break
            bearer = challenge[1].lower() == "bearer"
            match = _AUTH_PARAM.fullmatch(challenge[2] or "")
        if bearer and match and (key := match[1].lower()) in fields:
            value = match[2]
            result.setdefault(key, re.sub(r"\\(.)", r"\1", value[1:-1]) if value.startswith('"') else value)
    return result


def _well_known(url, name):
    return urlunsplit((url.scheme, url.netloc, name, "", ""))


def _discover(urls, *, timeout, allow_private_target):
    for url in dict.fromkeys(urls):
        try:
            return _request(url, timeout=timeout, allow_private_target=allow_private_target)
        except (_OAuthHTTPError, _OAuthResponseError):
            continue
    raise AuthError("OAuth metadata not found")


def discover_protected_resource(resource_url: str, *, www_authenticate: str | None = None,
                                timeout: float = 15.0) -> dict:
    resource = _transport_url(resource_url)
    local = is_loopback_host(resource.hostname)
    validate_oauth_url(resource_url, allow_private_target=local)
    known = "/.well-known/oauth-protected-resource"
    hint = parse_www_authenticate(www_authenticate or "").get("resource_metadata")
    urls = ([hint] if hint else []) + [_well_known(resource, known + resource.path), _well_known(resource, known)]
    metadata = _discover(urls, timeout=timeout, allow_private_target=local)
    if "resource" in metadata:
        reported = _transport_url(metadata["resource"])
        expected = canonical_resource_uri(resource_url)
        if canonical_resource_uri(metadata["resource"]) != expected:
            # An empty HTTP path is sent on the wire as '/'. No other path is interchangeable.
            if ((resource.path or "/") != (reported.path or "/")
                    or canonical_resource_uri(urlunsplit(reported._replace(path=resource.path))) != expected):
                raise AuthError("protected resource metadata resource mismatch")
    if "authorization_servers" in metadata:
        issuers = metadata["authorization_servers"]
        if not isinstance(issuers, list):
            raise AuthError("protected resource authorization_servers must be a list")
        for issuer in issuers:
            validate_oauth_url(issuer, allow_private_target=local)
    return metadata


def _server_metadata(metadata, *, allow_private_target):
    if "code_challenge_methods_supported" in metadata:
        methods = metadata["code_challenge_methods_supported"]
        if not isinstance(methods, list) or "S256" not in methods:
            raise AuthError("authorization server does not advertise PKCE S256")
    issuer = metadata.get("issuer")
    local_endpoints = allow_private_target and (not issuer or _is_local(issuer))
    for field, url in metadata.items():
        if field.endswith("_endpoint") or field == "jwks_uri":
            # A loopback issuer can use local mock endpoints, but a public issuer cannot.
            validate_oauth_url(url, allow_private_target=local_endpoints)
        elif field == "mtls_endpoint_aliases":
            if not isinstance(url, dict):
                raise AuthError("OAuth mTLS endpoint aliases must be an object")
            for endpoint in url.values():
                validate_oauth_url(endpoint, allow_private_target=local_endpoints)
    return metadata


def discover_authorization_server(issuer: str, *, timeout: float = 15.0,
                                  allow_private_target: bool = False) -> dict:
    parts = _transport_url(issuer)
    if "?" in issuer:
        raise AuthError("OAuth issuer must not contain a query")
    validate_oauth_url(issuer, allow_private_target=allow_private_target)
    path = parts.path.rstrip("/")
    urls = (_well_known(parts, "/.well-known/oauth-authorization-server" + path),
            _well_known(parts, "/.well-known/openid-configuration" + path),
            _well_known(parts, path + "/.well-known/openid-configuration"))
    metadata = _discover(urls, timeout=timeout, allow_private_target=allow_private_target)
    if metadata.get("issuer") != issuer:
        raise AuthError("authorization server metadata issuer mismatch")
    return _server_metadata(metadata, allow_private_target=allow_private_target)


def register_dynamic_client(registration_endpoint: str, *, redirect_uris: list[str],
                            grant_types: list[str] | None = None, client_name: str = "Steward",
                            timeout: float = 15.0, allow_private_target: bool = False) -> dict:
    document = {"client_name": client_name, "grant_types": (grant_types if grant_types is not None else
                ["authorization_code", "refresh_token"]), "token_endpoint_auth_method": "none",
                "response_types": ["code"] if redirect_uris else []}
    if redirect_uris:
        document["redirect_uris"] = redirect_uris
    client = _request(registration_endpoint, document=document, timeout=timeout,
                      allow_private_target=allow_private_target)
    if not isinstance(client.get("client_id"), str) or not client["client_id"]:
        raise AuthError("registration returned no client_id")
    return client


def make_pkce() -> tuple[str, str]:
    verifier = secrets.token_urlsafe(48)
    challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).rstrip(b"=").decode()
    return verifier, challenge


def make_state() -> str:
    return secrets.token_urlsafe(32)


def build_authorization_url(authorization_endpoint: str, *, client_id: str, redirect_uri: str,
                            code_challenge: str, state: str, resource: str | None = None,
                            scopes: list[str] | str | None = None, allow_private_target: bool | None = None) -> str:
    if allow_private_target is None:
        allow_private_target = _is_local(authorization_endpoint)
    validate_oauth_url(authorization_endpoint, allow_private_target=allow_private_target)
    params = {"response_type": "code", "client_id": client_id, "redirect_uri": redirect_uri,
              "code_challenge": code_challenge, "code_challenge_method": "S256", "state": state}
    parts = urlsplit(authorization_endpoint)
    query = [(k, v) for k, v in parse_qsl(parts.query, keep_blank_values=True)
             if k not in params and k not in {"resource", "scope"}]
    if resource:
        params["resource"] = canonical_resource_uri(resource)
    if scopes:
        params["scope"] = scopes if isinstance(scopes, str) else " ".join(scopes)
    return urlunsplit(parts._replace(query=urlencode(query + list(params.items()))))


def _client_form(form, client_id, client_secret, token_endpoint_auth_method):
    if not client_secret or token_endpoint_auth_method in {None, "none", "client_secret_post"}:
        if client_id:
            form["client_id"] = client_id
        if client_secret and token_endpoint_auth_method != "none":
            form["client_secret"] = client_secret
        return {}
    if token_endpoint_auth_method != "client_secret_basic":
        raise AuthError("unsupported OAuth client authentication method")
    credentials = f"{quote_plus(client_id)}:{quote_plus(client_secret)}".encode()
    return {"Authorization": "Basic " + base64.b64encode(credentials).decode()}


def _token_request(url, form, *, client_id, client_secret=None, token_endpoint_auth_method=None,
                   resource=None, timeout, allow_private_target):
    headers = _client_form(form, client_id, client_secret, token_endpoint_auth_method)
    if resource:
        form["resource"] = canonical_resource_uri(resource)
    return _request(url, form=form, headers=headers, timeout=timeout, allow_private_target=allow_private_target)


def _checked_tokens(tokens):
    if not isinstance(tokens.get("access_token"), str) or not re.fullmatch(r"[A-Za-z0-9._~+/-]+=*", tokens["access_token"]):
        raise AuthError("token endpoint returned no usable access token")
    token_type = tokens.get("token_type", "Bearer")
    if not isinstance(token_type, str) or token_type.lower() != "bearer":
        raise AuthError("token endpoint did not return a Bearer token")
    return tokens


def exchange_authorization_code(token_endpoint: str, *, code: str, redirect_uri: str, client_id: str,
                                code_verifier: str, resource: str | None = None, client_secret: str | None = None,
                                token_endpoint_auth_method: str | None = None, timeout: float = 15.0,
                                allow_private_target: bool | None = None) -> dict:
    if allow_private_target is None:
        allow_private_target = _is_local(token_endpoint)
    form = {"grant_type": "authorization_code", "code": code, "redirect_uri": redirect_uri,
            "code_verifier": code_verifier}
    return _checked_tokens(_token_request(token_endpoint, form, client_id=client_id, client_secret=client_secret,
                                          token_endpoint_auth_method=token_endpoint_auth_method, resource=resource,
                                          timeout=timeout, allow_private_target=allow_private_target))


def is_headless_env() -> bool:
    if any(os.environ.get(key) for key in ("SSH_CONNECTION", "SSH_CLIENT", "SSH_TTY", "WSL_DISTRO_NAME", "WSL_INTEROP")):
        return True
    return sys.platform not in {"darwin", "win32"} and not (os.environ.get("DISPLAY") or os.environ.get("WAYLAND_DISPLAY"))


def _callback_code(query, state):
    params = parse_qs(query, keep_blank_values=True)
    returned = params.get("state", [])
    if len(returned) != 1 or not hmac.compare_digest(returned[0].encode(), state.encode()):
        raise AuthError("OAuth callback state mismatch")
    if "error" in params:
        raise AuthError("OAuth authorization was denied")
    codes = params.get("code", [])
    if len(codes) != 1 or not codes[0]:
        raise AuthError("OAuth callback did not contain a code")
    return codes[0]


def _read_code(input_fn, redirect_uri, state):
    text = input_fn("Paste the callback URL or authorization code: ").strip()
    if not text:
        raise AuthError("no authorization code entered")
    if "://" not in text:
        return text
    parts = _transport_url(text)
    if urlunsplit(parts._replace(query="")) != redirect_uri:
        raise AuthError("unexpected OAuth callback URL")
    return _callback_code(parts.query, state)


def _console_input(prompt, *, done):
    # Do not leave a thread blocked in input() if the loopback callback wins.
    print(prompt, end="", flush=True)
    fd = sys.stdin.fileno()
    line = bytearray()
    while not done.is_set():
        if select([fd], [], [], 0.05)[0]:
            byte = os.read(fd, 1)
            if byte == b"\n" or (not byte and line):
                return line.decode(sys.stdin.encoding or "utf-8")
            if not byte:
                break
            line.extend(byte)
    raise EOFError


def _resolve_client(metadata, client_id, client_secret, cached_client, redirect_uris, grant_types, *, timeout,
                    allow_private_target):
    registered = False
    method = None
    if not client_id:
        cached_client = cached_client or {}
        endpoint = metadata.get("registration_endpoint")
        if (cached_client.get("registered_client") and cached_client.get("client_id")
                and cached_client.get("issuer") == metadata.get("issuer")
                and cached_client.get("registration_endpoint") == endpoint
                and cached_client.get("grant_types") == grant_types):
            client = cached_client
        elif endpoint:
            client = register_dynamic_client(endpoint, redirect_uris=redirect_uris, grant_types=grant_types,
                                             timeout=timeout, allow_private_target=allow_private_target)
        else:
            raise AuthError("OAuth needs a client_id or dynamic registration endpoint")
        client_id, client_secret = client["client_id"], client.get("client_secret")
        method = client.get("token_endpoint_auth_method")
        registered = True
    if "://" in client_id:
        validate_oauth_url(client_id, allow_private_target=allow_private_target)
    methods = metadata.get("token_endpoint_auth_methods_supported") or []
    if client_secret and method is None and "client_secret_basic" in methods:
        method = "client_secret_basic"
    return {"client_id": client_id, "client_secret": client_secret, "token_endpoint_auth_method": method,
            "registered_client": registered, "grant_types": grant_types}


def _client_credentials(client):
    return {field: client.get(field) for field in ("client_id", "client_secret", "token_endpoint_auth_method")}


def authorize_interactive(metadata: dict, *, resource: str | None = None, client_id: str | None = None,
                          client_secret: str | None = None, scopes: list[str] | str | None = None,
                          cached_client: dict | None = None, no_browser: bool = False, timeout: float = 15.0,
                          callback_timeout: float = 180.0, allow_private_target: bool | None = None,
                          input_fn=None, open_browser_fn=webbrowser.open, print_fn=print) -> dict:
    authorization_endpoint, token_endpoint = metadata.get("authorization_endpoint"), metadata.get("token_endpoint")
    if allow_private_target is None:
        allow_private_target = _is_local(metadata.get("issuer") or authorization_endpoint)
    _server_metadata(metadata, allow_private_target=allow_private_target)
    if not authorization_endpoint or not token_endpoint:
        raise AuthError("OAuth authorization and token endpoints are required")
    verifier, challenge = make_pkce()
    state = make_state()
    results = Queue()
    done = threading.Event()

    class Callback(BaseHTTPRequestHandler):
        timeout = 2.0

        def log_message(self, *args):
            pass  # The request target contains the authorization code.

        def do_GET(self):
            path, _, query = self.path.partition("?")
            if self.headers.get("Host") != host or path != "/callback":
                self.send_error(404)
                return
            try:
                code = _callback_code(query, state)
            except AuthError as exc:
                self.send_error(400, str(exc))
                return
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; charset=utf-8")
            self.end_headers()
            results.put(code)
            self.wfile.write(b"Authorization received. You can close this window.\n")

    def paste():
        try:
            read = input_fn if input_fn is not None else lambda prompt: _console_input(prompt, done=done)
            results.put(_read_code(read, redirect_uri, state))
        except (EOFError, OSError):
            pass  # A headless user may still use the loopback listener.
        except Exception as exc:
            results.put(exc)

    with HTTPServer(("127.0.0.1", 0), Callback) as server:
        host = f"127.0.0.1:{server.server_port}"
        redirect_uri = f"http://{host}/callback"
        client = _resolve_client(metadata, client_id, client_secret, cached_client, [redirect_uri],
                                 ["authorization_code", "refresh_token"], timeout=timeout,
                                 allow_private_target=allow_private_target)
        url = build_authorization_url(authorization_endpoint, client_id=client["client_id"],
                                      redirect_uri=redirect_uri, code_challenge=challenge, state=state,
                                      resource=resource, scopes=scopes, allow_private_target=allow_private_target)
        listener = threading.Thread(target=server.serve_forever, args=(0.02,), daemon=True)
        listener.start()
        reader = None
        try:
            print_fn(url)
            opened = False
            if not (no_browser or is_headless_env()):
                try:
                    opened = open_browser_fn(url)
                except (OSError, webbrowser.Error):
                    pass
            if not opened:
                reader = threading.Thread(target=paste, daemon=True)
                reader.start()
            try:
                code = results.get(timeout=callback_timeout)
            except Empty:
                raise AuthError("OAuth callback timed out") from None
            if isinstance(code, Exception):
                raise code
        finally:
            done.set()
            server.shutdown()
            listener.join()
            if reader and input_fn is None:
                reader.join()
    tokens = exchange_authorization_code(token_endpoint, code=code, redirect_uri=redirect_uri,
                                         code_verifier=verifier, resource=resource, timeout=timeout,
                                         allow_private_target=allow_private_target, **_client_credentials(client))
    return {**tokens, **client}


def _seconds(value, field):
    try:
        seconds = float(value)
        if not math.isfinite(seconds) or seconds < 0:
            raise ValueError
    except (ValueError, TypeError, OverflowError):
        raise AuthError(f"invalid OAuth {field}") from None
    return seconds


def authorize_device_code(metadata: dict, *, resource: str | None = None, client_id: str | None = None,
                          client_secret: str | None = None, scopes: list[str] | str | None = None,
                          cached_client: dict | None = None, timeout: float = 15.0,
                          allow_private_target: bool | None = None,
                          sleep_fn=time.sleep, print_fn=print) -> dict:
    endpoint, token_endpoint = metadata.get("device_authorization_endpoint"), metadata.get("token_endpoint")
    if allow_private_target is None:
        allow_private_target = _is_local(metadata.get("issuer") or endpoint)
    _server_metadata(metadata, allow_private_target=allow_private_target)
    if not endpoint or not token_endpoint:
        raise AuthError("OAuth device authorization and token endpoints are required")
    grant = "urn:ietf:params:oauth:grant-type:device_code"
    client = _resolve_client(metadata, client_id, client_secret, cached_client, [], [grant, "refresh_token"],
                             timeout=timeout, allow_private_target=allow_private_target)
    credentials = _client_credentials(client)
    form = {}
    if scopes:
        form["scope"] = scopes if isinstance(scopes, str) else " ".join(scopes)
    device = _token_request(endpoint, form, resource=resource, timeout=timeout,
                            allow_private_target=allow_private_target, **credentials)
    uri = device.get("verification_uri_complete") or device.get("verification_uri")
    validate_oauth_url(uri, allow_private_target=allow_private_target)
    if any(not isinstance(device.get(k), str) or not device[k] for k in ("device_code", "user_code")):
        raise AuthError("invalid OAuth device authorization response")
    interval = max(1, _seconds(device.get("interval", 5), "interval"))
    lifetime = _seconds(device.get("expires_in"), "expires_in")
    print_fn(f"Open {uri} and enter code {device['user_code']}")
    deadline = time.monotonic() + lifetime
    elapsed = 0.0
    while interval < min(lifetime - elapsed, deadline - time.monotonic()):
        sleep_fn(interval)
        elapsed += interval
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        try:
            tokens = _token_request(token_endpoint, {"grant_type": grant, "device_code": device["device_code"]},
                                    resource=resource, timeout=min(timeout, remaining),
                                    allow_private_target=allow_private_target, **credentials)
            return {**_checked_tokens(tokens), **client}
        except _OAuthHTTPError as exc:
            if exc.error == "slow_down":
                interval += 5
            elif exc.error == "expired_token":
                break
            elif exc.error != "authorization_pending":
                raise
    raise AuthError("OAuth device code expired")


def _updated_entry(entry, tokens):
    now = time.time()
    result = {**entry, "access_token": tokens["access_token"], "updated_at": now,
              "expires_at": now + _seconds(tokens["expires_in"], "expires_in") if "expires_in" in tokens else None}
    if tokens.get("refresh_token"):
        result["refresh_token"] = tokens["refresh_token"]
    if "scope" in tokens:
        result["scope"] = tokens["scope"]
    return result


def login_oauth(key: str, resource_url: str | None = None, *, oauth: dict | None = None,
                www_authenticate: str | None = None, probe: bool = True, client_id: str | None = None,
                client_secret: str | None = None, scopes: list[str] | str | None = None,
                no_browser: bool = False, device_code: bool = False, timeout: float = 15.0, **interaction) -> dict:
    """Log in a resource (OAuth discovery) or profile (declarative metadata). Returns the private entry."""
    declared = _declarative_metadata(oauth) if oauth is not None else {}
    key = declared.get("credential_key", key)
    resource = declared.get("resource", resource_url)
    issuer = declared.get("issuer")
    origin = resource or issuer or declared.get("token_endpoint")
    local = _is_local(origin)
    if resource:
        validate_oauth_url(resource, allow_private_target=local or oauth is not None)
        resource = canonical_resource_uri(resource)
    if resource and not issuer and not (
            declared.get("authorization_endpoint") or declared.get("device_authorization_endpoint")):
        if www_authenticate is None and probe:
            try:
                www_authenticate = _request(resource, probe=True, timeout=timeout, allow_private_target=local,
                                            headers={"Accept": "application/json, text/event-stream"})
            except _OAuthResponseError:
                pass  # The challenge is optional; try well-known metadata next.
        protected = discover_protected_resource(resource, www_authenticate=www_authenticate, timeout=timeout)
        issuers = protected.get("authorization_servers")
        if not isinstance(issuers, list) or not issuers or not isinstance(issuers[0], str):
            raise AuthError("protected resource did not advertise an authorization server")
        issuer = issuers[0]
    local_endpoints = local and (not issuer or _is_local(issuer))
    if issuer:
        validate_oauth_url(issuer, allow_private_target=local_endpoints)
    has_flow = ("device_authorization_endpoint" in declared
                or (not device_code and "authorization_endpoint" in declared))
    metadata = {}
    if issuer and (not has_flow or "token_endpoint" not in declared):
        metadata = discover_authorization_server(issuer, timeout=timeout, allow_private_target=local_endpoints)
    metadata.update({field: declared[field] for field in _ENDPOINTS if field in declared})
    if issuer:
        metadata["issuer"] = issuer
    cached = get_entry(key)
    if cached and cached.get("resource") != resource:
        cached = None
    args = dict(resource=resource, client_id=client_id or declared.get("client_id"), client_secret=client_secret,
                scopes=scopes if scopes is not None else declared.get("scopes",
                    parse_www_authenticate(www_authenticate or "").get("scope")), cached_client=cached,
                timeout=timeout, allow_private_target=local_endpoints)
    if device_code or (not metadata.get("authorization_endpoint") and metadata.get("device_authorization_endpoint")):
        tokens = authorize_device_code(metadata, **args, **interaction)
    else:
        tokens = authorize_interactive(metadata, no_browser=no_browser, **args, **interaction)
    entry = {**{field: metadata[field] for field in _ENDPOINTS | {"issuer"} if field in metadata},
             **_client_credentials(tokens), "registered_client": tokens["registered_client"],
             "grant_types": tokens["grant_types"], "resource": resource}
    entry = _updated_entry(entry, tokens)
    set_entry(key, entry)
    return entry


def _bound_entry(entry, resource):
    if entry and resource is not None and entry.get("resource"):
        if canonical_resource_uri(entry["resource"]) != canonical_resource_uri(resource):
            raise AuthRequiredError("OAuth credential is for a different resource")
    return entry


def _local_entry(entry):
    urls = [entry.get(k) for k in ("issuer", "resource") if entry.get(k)]
    return all(map(_is_local, urls)) if urls else _is_local(entry.get("token_endpoint"))


def _access_entry(key, *, resource=None, force_refresh=False, skew_seconds=60.0, timeout=15.0,
                  rejected=None, rejected_token=None):
    # Start before the locked read: that read can itself wait for a refresh to finish.
    started = time.time()
    before = _bound_entry(get_entry(key), resource)
    if not before or (not force_refresh and _usable(before, skew_seconds)):
        return before
    with _vault() as (path, entries):
        entry = _bound_entry(entries.get(key), resource)
        if not entry:
            return None
        if _usable(entry) and ((not force_refresh and _usable(entry, skew_seconds)) or entry != before
                               or (entry.get("updated_at") or 0) >= started
                               or (rejected is not None and entry != rejected)
                               or (rejected_token is not None and entry.get("access_token") != rejected_token)):
            return entry  # Another caller already refreshed/replaced the rejected generation.
        if not entry.get("refresh_token") or not entry.get("token_endpoint"):
            if not force_refresh and _usable(entry):
                return entry
            raise AuthRequiredError("OAuth credential requires login")
        form = {"grant_type": "refresh_token", "refresh_token": entry["refresh_token"]}
        try:
            tokens = _checked_tokens(_token_request(entry["token_endpoint"], form, resource=entry.get("resource"),
                                     timeout=timeout, allow_private_target=_local_entry(entry),
                                     **_client_credentials(entry)))
        except _OAuthHTTPError as exc:
            if exc.error == "invalid_grant" or exc.status in {400, 401}:
                entry.pop("refresh_token")
                entry["expires_at"] = 0
                _save_vault(path, entries)
                raise AuthRequiredError("OAuth refresh rejected; log in again") from None
            raise
        entries[key] = _updated_entry(entry, tokens)
        _save_vault(path, entries)
        return entries[key]


def get_access_token(key: str, *, resource: str | None = None, force_refresh: bool = False,
                     skew_seconds: float = 60.0, timeout: float = 15.0, rejected_token: str | None = None) -> str | None:
    entry = _access_entry(key, resource=resource, force_refresh=force_refresh, skew_seconds=skew_seconds,
                          timeout=timeout, rejected_token=rejected_token)
    return entry.get("access_token") if entry else None


def logout(key: str, *, timeout: float = 10.0) -> dict:
    with _vault() as (path, entries):
        entry = entries.pop(key, None)
        if entry is None:
            return {"removed": False, "revoked": False}
        revoked = False
        kind = "refresh_token" if entry.get("refresh_token") else "access_token"
        if entry.get("revocation_endpoint") and entry.get(kind):
            try:
                form = {"token": entry[kind], "token_type_hint": kind}
                headers = _client_form(form, **_client_credentials(entry)) if entry.get("client_id") else {}
                _request(entry["revocation_endpoint"], form=form, headers=headers, empty=True, timeout=timeout,
                         allow_private_target=_local_entry(entry))
                revoked = True
            except AuthError:
                pass
        _save_vault(path, entries)
        return {"removed": True, "revoked": revoked}


def profile_bearer_provider(resolved: dict) -> Callable[[bool], str | None] | None:
    oauth = resolved.get("oauth")
    if resolved.get("api_key") or oauth is None:
        return None
    key = oauth.get("credential_key") or profile_key(resolved["profile"])
    resource = oauth.get("resource") or resolved.get("base_url")
    previous = threading.local()

    def bearer(refresh):
        entry = _access_entry(key, resource=resource, force_refresh=refresh,
                              rejected=getattr(previous, "entry", None) if refresh else None)
        previous.entry = entry
        return entry.get("access_token") if entry else None

    return bearer



# -- OpenAI Official "Sign in with ChatGPT" (SIWC dynamic_agent_client) -------

OPENAI_SIWC_ISSUER = "https://auth.openai.com"
OPENAI_SIWC_AUTHORIZE_URL = "https://auth.openai.com/api/accounts/authorize"
OPENAI_SIWC_TOKEN_URL = "https://auth.openai.com/api/accounts/oauth/token"
OPENAI_SIWC_RESOURCE = "https://api.openai.com/v1"
OPENAI_SIWC_DIRECT_SCOPE = "chatgpt.tokens.use.direct"
OPENAI_SIWC_SCOPES = f"openid profile email offline_access resource.invoke {OPENAI_SIWC_DIRECT_SCOPE}"
OPENAI_SIWC_DYNAMIC_CLIENT = "dynamic_agent_client"


def openai_siwc_oauth_config(
    *,
    issuer: str = OPENAI_SIWC_ISSUER,
    authorize_url: str = OPENAI_SIWC_AUTHORIZE_URL,
    token_url: str = OPENAI_SIWC_TOKEN_URL,
    resource: str = OPENAI_SIWC_RESOURCE,
) -> dict:
    return {
        "issuer": issuer,
        "authorization_endpoint": authorize_url,
        "token_endpoint": token_url,
        "resource": resource,
        "scopes": OPENAI_SIWC_SCOPES.split(),
    }


def _siwc_host_id() -> str:
    existing = get_entry("host:openai_siwc")
    if isinstance(existing, dict):
        raw = str(existing.get("host_id") or "")
        if raw.startswith("urn:uuid:") and len(raw) == 45:
            return raw
    import uuid

    hid = f"urn:uuid:{uuid.uuid4()}"
    set_entry("host:openai_siwc", {"host_id": hid})
    return hid


def _jwt_claims(token: str | None) -> dict:
    if not isinstance(token, str) or token.count(".") < 2:
        return {}
    payload_b64 = token.split(".")[1]
    padded = payload_b64 + "=" * (-len(payload_b64) % 4)
    try:
        decoded = json.loads(base64.urlsafe_b64decode(padded).decode("utf-8"))
    except (ValueError, UnicodeDecodeError):
        return {}
    return decoded if isinstance(decoded, dict) else {}


def _parse_siwc_callback(query: str, state: str) -> tuple[str, str]:
    code = _callback_code(query, state)
    params = parse_qs(query, keep_blank_values=True)
    cid = (params.get("client_id") or [""])[0].strip()
    return code, cid


def login_openai_siwc(
    profile: str = "chatgpt",
    *,
    issuer: str = OPENAI_SIWC_ISSUER,
    authorize_url: str = OPENAI_SIWC_AUTHORIZE_URL,
    token_url: str = OPENAI_SIWC_TOKEN_URL,
    resource: str = OPENAI_SIWC_RESOURCE,
    callback_port: int = 1455,
    no_browser: bool = False,
    timeout: float = 20.0,
    callback_timeout: float = 180.0,
    input_fn=None,
    open_browser_fn=webbrowser.open,
    print_fn=print,
) -> dict:
    """Authorize Steward via OpenAI's official Sign in with ChatGPT flow."""
    allow_private = _is_local(issuer) and _is_local(authorize_url) and _is_local(token_url)
    validate_oauth_url(authorize_url, allow_private_target=allow_private)
    validate_oauth_url(token_url, allow_private_target=allow_private)
    validate_oauth_url(resource, allow_private_target=allow_private or _is_local(resource))

    key = profile_key(profile)
    host_id = _siwc_host_id()
    cached = get_entry(key) or {}
    prior_cid = (
        str(cached["client_id"])
        if cached.get("siwc") and cached.get("issuer") == issuer and isinstance(cached.get("client_id"), str)
        else ""
    )
    prior_email = str(cached.get("account_email") or "") if prior_cid else ""

    verifier, challenge = make_pkce()
    state = make_state()
    nonce = make_state()
    results: Queue = Queue()
    done = threading.Event()

    class Callback(BaseHTTPRequestHandler):
        timeout = 2.0

        def log_message(self, *args):
            pass

        def do_GET(self):
            path, _, query = self.path.partition("?")
            if self.headers.get("Host") != host or path != "/auth/callback":
                self.send_error(404)
                return
            try:
                pair = _parse_siwc_callback(query, state)
            except AuthError as exc:
                self.send_error(400, str(exc))
                return
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; charset=utf-8")
            self.end_headers()
            results.put(pair)
            self.wfile.write(b"ChatGPT authorization received for Steward. You can close this window.\n")

    try:
        server = HTTPServer(("127.0.0.1", callback_port), Callback)
    except OSError:
        server = HTTPServer(("127.0.0.1", 0), Callback)

    def paste():
        try:
            read = input_fn if input_fn is not None else lambda prompt: _console_input(prompt, done=done)
            text = read("Paste the callback URL from your browser: ").strip()
            if not text:
                raise AuthError("no callback URL entered")
            parts = _transport_url(text)
            if urlunsplit(parts._replace(query="")) != redirect_uri:
                raise AuthError("unexpected OAuth callback URL")
            results.put(_parse_siwc_callback(parts.query, state))
        except (EOFError, OSError):
            pass
        except Exception as exc:
            results.put(exc)

    with server:
        host = f"127.0.0.1:{server.server_port}"
        redirect_uri = f"http://{host}/auth/callback"
        params = [
            ("client_id", prior_cid or OPENAI_SIWC_DYNAMIC_CLIENT),
            *( [("login_hint", prior_email)] if prior_cid and prior_email else [("agent_name_hint", "steward")] ),
            ("ext_agent_host_id", host_id),
            ("response_type", "code"),
            ("redirect_uri", redirect_uri),
            ("resource", resource),
            ("scope", OPENAI_SIWC_SCOPES),
            ("state", state),
            ("nonce", nonce),
            ("code_challenge", challenge),
            ("code_challenge_method", "S256"),
        ]
        auth_url = f"{authorize_url}?{urlencode(params)}"
        listener = threading.Thread(target=server.serve_forever, args=(0.02,), daemon=True)
        listener.start()
        reader = None
        try:
            print_fn(auth_url)
            opened = False
            if not (no_browser or is_headless_env()):
                try:
                    opened = open_browser_fn(auth_url)
                except (OSError, webbrowser.Error):
                    pass
            if not opened:
                reader = threading.Thread(target=paste, daemon=True)
                reader.start()
            try:
                outcome = results.get(timeout=callback_timeout)
            except Empty:
                raise AuthError("ChatGPT OAuth callback timed out") from None
            if isinstance(outcome, Exception):
                raise outcome
            code, returned_cid = outcome
        finally:
            done.set()
            server.shutdown()
            listener.join()
            if reader and input_fn is None:
                reader.join()

    if prior_cid and returned_cid and returned_cid != prior_cid:
        raise AuthError("OpenAI returned a mismatched client_id for existing registration")
    client_id = returned_cid or prior_cid
    if not client_id:
        raise AuthError("OpenAI callback did not return a dynamic client_id")

    raw_tokens = _token_request(
        token_url,
        {
            "grant_type": "authorization_code",
            "code": code,
            "code_verifier": verifier,
            "redirect_uri": redirect_uri,
        },
        client_id=client_id,
        resource=resource,
        timeout=timeout,
        allow_private_target=allow_private,
    )
    if "token_type" not in raw_tokens and isinstance(raw_tokens.get("access_token"), str):
        raw_tokens = {**raw_tokens, "token_type": "Bearer"}
    tokens = _checked_tokens(raw_tokens)

    id_token = tokens.get("id_token")
    claims = _jwt_claims(id_token)
    if not claims:
        raise AuthError("OpenAI token response did not include a readable id_token")
    if str(claims.get("iss") or "").rstrip("/") != issuer.rstrip("/"):
        raise AuthError("OpenAI id_token issuer mismatch")
    aud = claims.get("aud")
    aud_ok = (aud == client_id) or (isinstance(aud, list) and client_id in aud)
    if not aud_ok:
        raise AuthError("OpenAI id_token audience mismatch")
    if claims.get("nonce") != nonce:
        raise AuthError("OpenAI id_token nonce mismatch")

    granted_scopes = str(tokens.get("scope") or "").split()
    if granted_scopes and OPENAI_SIWC_DIRECT_SCOPE not in granted_scopes:
        raise AuthError(
            f"OpenAI did not grant {OPENAI_SIWC_DIRECT_SCOPE}; this ChatGPT plan may not support API delegation"
        )

    email = str(claims.get("email") or claims.get("sub") or "")
    auth_claim = claims.get("https://api.openai.com/auth")
    if not isinstance(auth_claim, dict):
        auth_claim = _jwt_claims(tokens.get("access_token")).get("https://api.openai.com/auth")
    plan = str(auth_claim.get("chatgpt_plan_type") or "") if isinstance(auth_claim, dict) else ""

    entry = _updated_entry(
        {
            "issuer": issuer,
            "authorization_endpoint": authorize_url,
            "token_endpoint": token_url,
            "resource": canonical_resource_uri(resource),
            "client_id": client_id,
            "registered_client": True,
            "grant_types": ["authorization_code", "refresh_token"],
            "siwc": True,
            "siwc_host_id": host_id,
            "account_email": email,
            "chatgpt_plan": plan,
        },
        tokens,
    )
    set_entry(key, entry)
    return {
        "profile": profile,
        "email": email,
        "plan": plan,
        "client_id": client_id,
        "base_url": resource,
        "api": "responses",
    }
