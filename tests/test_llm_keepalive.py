"""Exercise the socket lifecycle over real HTTP/1.1, without provider credentials."""
import asyncio
import socket
import threading
import time
from contextlib import closing
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from steward.llm import ModelTransportError, OpenAIStreamClient


def reply(handler):
    # The HTTP body continues after the parser's [DONE] boundary.
    body = b'data: {"choices":[{"delta":{"content":"ok"}}]}\n\ndata: [DONE]\n\n: trailing data\n\n'
    handler.send_response(200)
    handler.send_header('Content-Type', 'text/event-stream')
    handler.send_header('Content-Length', str(len(body)))
    handler.end_headers()
    handler.wfile.write(body)


class Server(ThreadingHTTPServer):
    accept_count = 0
    respond = staticmethod(reply)

    def get_request(self):
        connection = super().get_request()
        self.accept_count += 1
        return connection

    def client(self, **kwargs):
        return closing(OpenAIStreamClient(f'http://127.0.0.1:{self.server_port}', 'model',
                                          max_retries=0, **kwargs))


class Handler(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'

    def do_POST(self):
        self.rfile.read(int(self.headers['Content-Length']))
        self.server.respond(self)

    def log_message(self, *args):
        pass


@pytest.fixture
def server():
    with Server(('127.0.0.1', 0), Handler) as srv:
        thread = threading.Thread(target=srv.serve_forever, args=(0.02,))
        thread.start()
        try:
            yield srv
        finally:
            srv.shutdown()
            thread.join()


def request(client):
    assert asyncio.run(client.complete([])).text == 'ok'


def test_reuse_and_loopback_bypass(server, monkeypatch):
    for scheme in ('http', 'https'):
        for var in (scheme + '_proxy', scheme.upper() + '_PROXY'):
            monkeypatch.setenv(var, 'http://127.0.0.1:1')
    for var in ('no_proxy', 'NO_PROXY'):
        monkeypatch.delenv(var, raising=False)
    with server.client() as client:
        request(client)
        request(client)
        assert server.accept_count == 1


def test_stale_socket_retries_without_backoff(server):
    closed = threading.Event()

    def stale(handler):
        reply(handler)
        handler.close_connection = True  # No Connection: close header.
        handler.connection.shutdown(socket.SHUT_RDWR)
        closed.set()

    server.respond = stale
    with server.client(retry_backoff=60) as client:
        request(client)
        assert closed.wait(2)
        server.respond = reply
        request(client)
        assert server.accept_count == 2
        assert len(client.telemetry.attempts) == 2


def test_idle_expiration(server):
    with server.client(idle_ttl=.02) as client:
        request(client)
        time.sleep(.04)
        request(client)
        assert server.accept_count == 2


def test_abort_interrupts_read_and_discards_connection(server):
    streaming, disconnected = threading.Event(), threading.Event()

    def stall(handler):
        handler.send_response(200)
        handler.send_header('Content-Type', 'text/event-stream')
        handler.send_header('Transfer-Encoding', 'chunked')
        handler.end_headers()
        handler.wfile.write(b'3\r\n:\n\n\r\n')
        streaming.set()
        handler.connection.settimeout(3)
        if not handler.connection.recv(1):
            disconnected.set()

    async def cancel(client):
        task = asyncio.create_task(client.complete([]))
        assert await asyncio.to_thread(streaming.wait, 2)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert await asyncio.to_thread(disconnected.wait, .5)

    with server.client() as client:
        request(client)
        server.respond = stall
        asyncio.run(cancel(client))
        server.respond = reply
        request(client)
        assert server.accept_count == 2


def test_concurrent_requests_lease_distinct_sockets(server):
    barrier = threading.Barrier(2, timeout=2)

    def overlap(handler):
        barrier.wait()
        reply(handler)

    async def pair(client):
        replies = await asyncio.gather(client.complete([]), client.complete([]))
        assert [r.text for r in replies] == ['ok', 'ok']

    server.respond = overlap
    with server.client() as client:
        asyncio.run(pair(client))
        asyncio.run(pair(client))
        assert server.accept_count == 2


def test_http_proxy_absolute_target_auth_and_no_proxy(server, monkeypatch):
    calls = []

    def capture(handler):
        calls.append((handler.path, handler.headers.get('Proxy-Authorization')))
        reply(handler)

    server.respond = capture
    monkeypatch.setenv('http_proxy', f'http://u:p@127.0.0.1:{server.server_port}')
    monkeypatch.setenv('no_proxy', 'unused.example')
    url = f'http://model.invalid:{server.server_port}'
    with closing(OpenAIStreamClient(url, 'm', max_retries=0)) as client:
        request(client)
        request(client)
        assert calls == [(url + '/chat/completions', 'Basic dTpw')] * 2
        assert server.accept_count == 1

        resolve = socket.getaddrinfo
        monkeypatch.setattr(socket, 'getaddrinfo', lambda host, *args: resolve('127.0.0.1', *args))
        monkeypatch.setenv('no_proxy', 'model.invalid')
        request(client)
        assert calls[-1] == ('/chat/completions', None)
        assert server.accept_count == 2


def test_https_target_tunnels_without_leaking_origin_headers(server, monkeypatch):
    calls = []

    def reject(handler):
        calls.append((handler.path, handler.headers.get('Proxy-Authorization'), handler.headers.get('Authorization')))
        handler.send_error(407)

    monkeypatch.setattr(Handler, 'do_CONNECT', reject, raising=False)
    monkeypatch.setenv('https_proxy', f'http://u:p@127.0.0.1:{server.server_port}')
    monkeypatch.setenv('no_proxy', 'unused.example')
    with closing(OpenAIStreamClient('https://model.invalid', 'm', api_key='secret', max_retries=0)) as client:
        with pytest.raises(ModelTransportError, match='407'):
            asyncio.run(client.complete([]))
    assert calls == [('model.invalid:443', 'Basic dTpw', None)]
