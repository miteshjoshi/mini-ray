"""Serving wire version 1, matching mini-ray-launcher::serve.

Framing (4-byte big-endian length + UTF-8 JSON) is shared with protocol.py; the envelope
uses `replica_id` and the message set below. Errors never include payloads: Hello carries
a launch token and prompts/outputs may be sensitive.
"""

import json
import struct
import uuid

try:
    from .protocol import (MAX_FRAME_BYTES, ProtocolError, _fields, _read_exact,
                           _reject_constant, _require, _text, _uint, _unique_fields)
except ImportError:  # run as a script: this directory is on sys.path
    from protocol import (MAX_FRAME_BYTES, ProtocolError, _fields, _read_exact,
                          _reject_constant, _require, _text, _uint, _unique_fields)

SERVE_WIRE_VERSION = 1
MAX_PROMPT_BYTES = 16 * 1024
MAX_TOKEN_BYTES = 1024
MAX_GENERATE_TOKENS = 4096
U32_MAX = (1 << 32) - 1
_REQUEST_ID_CHARS = set("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_")
FINISH_REASONS = ("stop", "length")


def _request_id(value):
    _require(type(value) is str and 1 <= len(value) <= 128
             and set(value) <= _REQUEST_ID_CHARS, "invalid request_id")


def validate(envelope):
    _fields(envelope, ("wire_version", "replica_id", "sequence", "kind", "payload"))
    _uint(envelope["wire_version"], U32_MAX)
    _require(envelope["wire_version"] == SERVE_WIRE_VERSION, "unsupported wire version")
    identity = envelope["replica_id"]
    _require(type(identity) is str, "invalid replica UUID")
    try:
        canonical = str(uuid.UUID(identity))
    except (ValueError, AttributeError):
        raise ProtocolError("invalid replica UUID") from None
    _require(identity == canonical, "replica UUID must use canonical lowercase form")
    _uint(envelope["sequence"])
    _require(envelope["sequence"] > 0, "sequence must be positive")
    kind, payload = envelope["kind"], envelope["payload"]
    _require(type(kind) is str, "invalid message kind")
    if kind == "hello":
        _fields(payload, ("token",))
        token = payload["token"]
        _require(type(token) is str and len(token) == 64
                 and all(c in "0123456789abcdef" for c in token), "invalid launch token")
    elif kind in ("hello_ack", "shutdown"):
        _fields(payload, ())
    elif kind == "ready":
        _fields(payload, ("model",))
        _text(payload["model"], 256)
    elif kind == "generate":
        _fields(payload, ("request_id", "prompt", "max_tokens"))
        _request_id(payload["request_id"])
        _text(payload["prompt"], MAX_PROMPT_BYTES)
        _uint(payload["max_tokens"], MAX_GENERATE_TOKENS)
        _require(payload["max_tokens"] >= 1, "max_tokens must be positive")
    elif kind == "token":
        _fields(payload, ("request_id", "index", "text"))
        _request_id(payload["request_id"])
        _uint(payload["index"], U32_MAX)
        _text(payload["text"], MAX_TOKEN_BYTES)
    elif kind == "completed":
        _fields(payload, ("request_id", "prompt_tokens", "completion_tokens", "finish_reason"))
        _request_id(payload["request_id"])
        _uint(payload["prompt_tokens"], U32_MAX)
        _uint(payload["completion_tokens"], U32_MAX)
        _require(payload["finish_reason"] in FINISH_REASONS, "invalid finish_reason")
    elif kind == "request_failed":
        _fields(payload, ("request_id", "code", "message"))
        _request_id(payload["request_id"])
        _text(payload["code"], 128)
        _text(payload["message"], 4096)
    elif kind == "fatal":
        _fields(payload, ("code", "message"))
        _text(payload["code"], 128)
        _text(payload["message"], 4096)
    else:
        raise ProtocolError("unknown message kind")


def read_frame(reader):
    first = reader.read(1)
    if first == b"":
        return None
    header = first + _read_exact(reader, 3)
    length = struct.unpack(">I", header)[0]
    _require(1 <= length <= MAX_FRAME_BYTES, "invalid frame length")
    body = _read_exact(reader, length)
    try:
        envelope = json.loads(body.decode("utf-8"), object_pairs_hook=_unique_fields,
                              parse_constant=_reject_constant)
    except (UnicodeError, ValueError, RecursionError):
        raise ProtocolError("invalid IPC JSON or message schema") from None
    validate(envelope)
    return envelope


def encode_frame(envelope):
    validate(envelope)
    try:
        body = json.dumps(envelope, ensure_ascii=False, allow_nan=False,
                          separators=(",", ":")).encode("utf-8")
    except (ValueError, UnicodeError, RecursionError):
        raise ProtocolError("invalid IPC JSON or message schema") from None
    _require(1 <= len(body) <= MAX_FRAME_BYTES, "invalid frame length")
    return struct.pack(">I", len(body)) + body


class ServeSession:
    """Ordering checks for one replica channel (one active request at a time)."""

    def __init__(self, replica_id):
        self.replica_id = replica_id
        self.sequences = {"parent": 0, "child": 0}
        self.state = "hello"
        self.active = None
        self.next_index = 0

    def outgoing(self, kind, payload):
        envelope = {"wire_version": SERVE_WIRE_VERSION, "replica_id": self.replica_id,
                    "sequence": self.sequences["child"] + 1, "kind": kind, "payload": payload}
        self._observe("child", envelope)
        return envelope

    def incoming(self, envelope):
        self._observe("parent", envelope)
        return envelope

    def _observe(self, sender, envelope):
        validate(envelope)
        _require(envelope["replica_id"] == self.replica_id, "wrong replica identity")
        if self.sequences[sender] == 0:
            _require(envelope["sequence"] == 1, "first sequence must be one")
        _require(envelope["sequence"] > self.sequences[sender], "duplicate or regressing sequence")
        kind, payload = envelope["kind"], envelope["payload"]
        state = self.state
        if (state, sender, kind) == ("hello", "child", "hello"):
            next_state = "hello_ack"
        elif (state, sender, kind) == ("hello_ack", "parent", "hello_ack"):
            next_state = "loading"
        elif (state, sender, kind) == ("loading", "child", "ready"):
            next_state = "idle"
        elif (state, sender, kind) == ("idle", "parent", "generate"):
            self.active, self.next_index = payload["request_id"], 0
            next_state = "generating"
        elif state == "generating" and sender == "child" and kind in (
                "token", "completed", "request_failed"):
            _require(payload["request_id"] == self.active, "message for unknown request")
            if kind == "token":
                _require(payload["index"] == self.next_index, "token index out of order")
                self.next_index += 1
                next_state = "generating"
            else:
                if kind == "completed":
                    # Chunks carry one or more tokens each.
                    _require(payload["completion_tokens"] >= self.next_index,
                             "completion_tokens is fewer than streamed chunks")
                self.active = None
                next_state = "idle"
        elif (state, sender, kind) == ("idle", "parent", "shutdown"):
            next_state = "draining"
        elif sender == "child" and kind == "fatal" and state in (
                "hello_ack", "loading", "idle", "generating"):
            next_state = "terminal"
        else:
            raise ProtocolError("wrong message direction or conversation order")
        self.sequences[sender] = envelope["sequence"]
        self.state = next_state
