"""Exercise the Python serve loop with synthetic engine events and a local byte stream."""

import contextlib
import io
from pathlib import Path
import sys
import uuid

sys.path.insert(0, str(Path("python/mini_ray_worker").resolve()))
from engines.base import RequestError
from replica_worker import serve
from serve_protocol import ServeSession, encode_frame, read_frame
from protocol import ProtocolError


class Channel:
    def __init__(self, identity, disconnect):
        self.disconnect = disconnect
        self.sent = []

        def frame(sequence, kind, **payload):
            return encode_frame(dict(replica_id=identity, wire_version=1, sequence=sequence,
                                     kind=kind, payload=payload))

        self.incoming = io.BytesIO(frame(1, "hello_ack")
                                   + frame(2, "generate", prompt="ok", max_tokens=2, request_id="r")
                                   + frame(3, "shutdown"))

    def recv(self, count):
        return self.incoming.read(count)

    def sendall(self, data):
        frame = read_frame(io.BytesIO(data))
        kind = frame["kind"]
        if kind == "request_failed":
            assert frame["payload"]["code"] == "界" * 42
        if self.disconnect and kind in ("token", "fatal"):
            raise BrokenPipeError()
        self.sent.append(kind)


class Engine:
    name = "probe"

    def __init__(self, events, rejection):
        self.events = events
        self.rejection = rejection

    def load(self, model):
        pass

    def generate(self, *args):
        if self.rejection:
            raise RequestError("界" * 50, self.rejection)
        try:
            yield "partial"
        finally:
            self.events.append("close stream")

    def shutdown(self):
        self.events.append("engine shutdown")


def run(rejection=None):
    identity = str(uuid.uuid4())
    channel = Channel(identity, disconnect=rejection is None)
    events = []
    with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
        try:
            serve(channel, ServeSession(identity), Engine(events, rejection), "fixture", "a" * 64)
        except (BrokenPipeError, ProtocolError) as error:
            events.insert(0, type(error).__name__)
    return channel.sent, events


if __name__ == "__main__":
    sent, events = run("x" * 2049)
    assert sent[-1] == "request_failed" and events == ["engine shutdown"]
    print("ASCII control", sent, events)
    sent, events = run("é" * 2049)
    assert sent[-1] == "request_failed" and events == ["engine shutdown"]
    print("Multibyte rejection", sent, events)
    sent, events = run()
    assert events == ["BrokenPipeError", "close stream", "engine shutdown"]
    print("Disconnect", sent, events)
