"""Wire version 1, matching mini-ray-launcher::protocol and ::session.

read_frame/write_frame operate on binary streams. Callers own deadlines and flushing.
No payloads are included in errors: Hello carries a private launch token.
"""

import json
import math
import struct
import uuid

WIRE_VERSION = 1
MAX_FRAME_BYTES = 64 * 1024
U64_MAX = (1 << 64) - 1


class ProtocolError(ValueError):
    pass


def _require(condition, message):
    if not condition:
        raise ProtocolError(message)


def _fields(value, names):
    _require(type(value) is dict and set(value) == set(names), "invalid message fields")


def _uint(value, maximum=U64_MAX):
    _require(type(value) is int and 0 <= value <= maximum, "invalid unsigned integer")


def _number(value):
    _require(type(value) in (int, float), "invalid numeric field")
    try:
        finite = math.isfinite(value)
    except OverflowError:
        finite = False
    _require(finite, "numeric field must be finite")


def _text(value, maximum):
    _require(type(value) is str, "invalid text field")
    try:
        length = len(value.encode("utf-8"))
    except UnicodeError:
        raise ProtocolError("invalid Unicode text") from None
    _require(1 <= length <= maximum, "text length outside limit")


def validate_config(config):
    _fields(config, ("learning_rate", "steps", "seed"))
    _number(config["learning_rate"])
    _require(config["learning_rate"] > 0, "learning_rate must be positive")
    _uint(config["steps"], 100_000)
    _require(config["steps"] >= 1, "steps must be positive")
    _uint(config["seed"], (1 << 32) - 1)


def validate(envelope):
    _fields(envelope, ("wire_version", "invocation_id", "sequence", "kind", "payload"))
    _uint(envelope["wire_version"], (1 << 32) - 1)
    _require(envelope["wire_version"] == WIRE_VERSION, "unsupported wire version")
    identity = envelope["invocation_id"]
    _require(type(identity) is str, "invalid invocation UUID")
    try:
        canonical = str(uuid.UUID(identity))
    except (ValueError, AttributeError):
        raise ProtocolError("invalid invocation UUID") from None
    _require(identity == canonical, "invocation UUID must use canonical lowercase form")
    _uint(envelope["sequence"])
    _require(envelope["sequence"] > 0, "sequence must be positive")
    kind, payload = envelope["kind"], envelope["payload"]
    _require(type(kind) is str, "invalid message kind")
    if kind == "hello":
        _fields(payload, ("token",))
        token = payload["token"]
        _require(type(token) is str and len(token) == 64
                 and all(c in "0123456789abcdef" for c in token), "invalid launch token")
    elif kind in ("hello_ack", "ready", "started", "cancelled"):
        _fields(payload, ())
    elif kind == "run":
        _fields(payload, ("config",))
        validate_config(payload["config"])
    elif kind == "metric":
        _fields(payload, ("step", "loss"))
        _uint(payload["step"])
        _number(payload["loss"])
    elif kind == "result":
        _fields(payload, ("initial_loss", "final_loss", "model_file"))
        _number(payload["initial_loss"])
        _number(payload["final_loss"])
        _require(payload["model_file"] == "model.pt", "model_file must be model.pt")
    elif kind == "error":
        _fields(payload, ("code", "message"))
        _text(payload["code"], 128)
        _text(payload["message"], 4096)
    elif kind == "cancel":
        _fields(payload, ("reason",))
        _text(payload["reason"], 1024)
    else:
        raise ProtocolError("unknown message kind")


def _unique_fields(pairs):
    result = {}
    for key, value in pairs:
        _require(key not in result, "duplicate JSON field")
        result[key] = value
    return result


def _reject_constant(_value):
    raise ProtocolError("nonstandard JSON numeric constant")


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


def _read_exact(reader, count):
    data = bytearray()
    while len(data) < count:
        part = reader.read(count - len(data))
        if not part:
            raise ProtocolError("truncated frame")
        data.extend(part)
    return bytes(data)


def write_frame(writer, envelope):
    validate(envelope)
    try:
        body = json.dumps(envelope, ensure_ascii=False, allow_nan=False,
                          separators=(",", ":")).encode("utf-8")
    except (ValueError, UnicodeError, RecursionError):
        raise ProtocolError("invalid IPC JSON or message schema") from None
    _require(1 <= len(body) <= MAX_FRAME_BYTES, "invalid frame length")
    data = struct.pack(">I", len(body)) + body
    offset = 0
    while offset < len(data):
        written = writer.write(data[offset:])
        _require(type(written) is int and 0 < written <= len(data) - offset,
                 "stream made no write progress")
        offset += written


class Session:
    """Validate direction/order and monotonic sequences before advancing state."""

    def __init__(self, role, invocation_id):
        _require(role in ("parent", "child"), "invalid role")
        self.role = role
        self.invocation_id = invocation_id
        self.sequences = {"parent": 0, "child": 0}
        self.state = "hello"

    def outgoing(self, kind, payload):
        envelope = {"wire_version": WIRE_VERSION, "invocation_id": self.invocation_id,
                    "sequence": self.sequences[self.role] + 1, "kind": kind, "payload": payload}
        self._observe(self.role, envelope)
        return envelope

    def incoming(self, envelope):
        sender = "child" if self.role == "parent" else "parent"
        self._observe(sender, envelope)
        return envelope

    def _observe(self, sender, envelope):
        validate(envelope)
        _require(envelope["invocation_id"] == self.invocation_id, "wrong invocation identity")
        if self.sequences[sender] == 0:
            _require(envelope["sequence"] == 1, "first sequence must be one")
        _require(envelope["sequence"] > self.sequences[sender], "duplicate or regressing sequence")
        kind = envelope["kind"]
        transitions = {
            ("hello", "child", "hello"): "hello_ack",
            ("hello_ack", "parent", "hello_ack"): "ready",
            ("ready", "child", "ready"): "run",
            ("run", "parent", "run"): "started",
            ("started", "child", "started"): "running",
            ("running", "child", "metric"): "running",
            ("running", "child", "result"): "terminal",
            ("started", "parent", "cancel"): "cancelling",
            ("running", "parent", "cancel"): "cancelling",
            ("cancelling", "child", "started"): "cancelling",
            ("cancelling", "child", "metric"): "cancelling",
            ("cancelling", "child", "result"): "terminal",
            ("cancelling", "child", "cancelled"): "terminal",
        }
        if sender == "child" and kind == "error" and self.state in (
                "ready", "run", "started", "running", "cancelling"):
            next_state = "terminal"
        else:
            next_state = transitions.get((self.state, sender, kind))
        _require(next_state is not None, "wrong message direction or conversation order")
        self.sequences[sender] = envelope["sequence"]
        self.state = next_state
