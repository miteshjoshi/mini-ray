"""Protocol fixture only: the model artifact is test bytes, never PyTorch weights."""

import argparse
import io
import json
import os
from pathlib import Path
import socket
import struct
import sys
import time
import uuid

# Direct script execution places this directory on sys.path.
from protocol import Session, read_frame, write_frame


class SocketReader:
    def __init__(self, connection):
        self.connection = connection

    def read(self, count):
        return self.connection.recv(count)


def raw_frame(envelope):
    body = json.dumps(envelope, separators=(",", ":")).encode()
    return struct.pack(">I", len(body)) + body


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--socket", required=True)
    parser.add_argument("--invocation", required=True)
    parser.add_argument("--scenario", default="success")
    args = parser.parse_args()
    Path("fixture.pid").write_text(str(os.getpid()))
    if args.scenario == "early_exit":
        return 7
    if args.scenario == "hang_before_connect":
        time.sleep(60)
        return 0
    token = os.environ.pop("MINIRAY_LAUNCH_TOKEN")
    session = Session("child", args.invocation)
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as connection:
        connection.settimeout(10)
        connection.connect(args.socket)
        reader = SocketReader(connection)

        def send(envelope):
            output = io.BytesIO()
            write_frame(output, envelope)
            data = output.getvalue()
            chunk = 1 if args.scenario == "fragmented" else len(data)
            for offset in range(0, len(data), chunk):
                connection.sendall(data[offset:offset + chunk])

        hello = session.outgoing("hello", {"token": token})
        if args.scenario == "wrong_token":
            hello["payload"]["token"] = "0" * 64
        elif args.scenario == "wrong_version":
            hello["wire_version"] = 2
        elif args.scenario == "wrong_invocation":
            hello["invocation_id"] = str(uuid.uuid4())
        # These scenarios deliberately bypass schema validation.
        if args.scenario in ("wrong_version", "wrong_invocation", "wrong_token"):
            connection.sendall(raw_frame(hello))
            return 0
        send(hello)
        ack = session.incoming(read_frame(reader))
        assert ack["kind"] == "hello_ack"
        if args.scenario == "application_error":
            send(session.outgoing("error", {"code": "fixture_failure", "message": "fixture reports failure"}))
            return 1
        ready = session.outgoing("ready", {})
        if args.scenario == "wrong_sequence":
            ready["sequence"] = 1
            connection.sendall(raw_frame(ready))
            return 0
        send(ready)
        run = session.incoming(read_frame(reader))
        assert run["kind"] == "run"
        config = run["payload"]["config"]
        print("fixture received", json.dumps(config, sort_keys=True), flush=True)
        print("fixture diagnostic", file=sys.stderr, flush=True)
        send(session.outgoing("started", {}))
        if args.scenario == "no_result":
            return 0
        if args.scenario == "hang_running":
            time.sleep(60)
            return 0
        if args.scenario == "quiet_running":
            # The control channel can be idle longer than the frame budget.
            time.sleep(0.3)
        if args.scenario == "slow_frame":
            # An incomplete frame must not reset its budget on every byte.
            for byte in struct.pack(">I", 200) + b" " * 200:
                connection.sendall(bytes([byte]))
                time.sleep(0.04)
            return 0
        if args.scenario == "oversized_frame":
            connection.sendall(struct.pack(">I", 65537))
            return 0
        if args.scenario == "truncated_frame":
            connection.sendall(struct.pack(">I", 100) + b"{")
            return 0
        frames = []
        for step in range(3):
            frames.append(session.outgoing("metric", {"step": step, "loss": 3.0 / (step + 1)}))
        if args.scenario != "missing_artifact":
            Path("model.pt").write_bytes(b"mini-ray fixture artifact; not PyTorch weights\n")
        if args.scenario == "escaping_artifact":
            outside = Path.cwd().parent / (args.invocation + "-outside.pt")
            outside.write_bytes(b"outside invocation")
            Path("model.pt").unlink()
            Path("model.pt").symlink_to(outside)
        result = session.outgoing("result", {"initial_loss": 3.0, "final_loss": 0.125,
                                             "model_file": "model.pt"})
        frames.append(result)
        if args.scenario == "malformed_result":
            result["payload"]["final_loss"] = "invalid"
            connection.sendall(raw_frame(result))
            return 0
        if args.scenario == "duplicate_result":
            frames.append(dict(result, sequence=result["sequence"] + 1))
        if args.scenario == "coalesced":
            connection.sendall(b"".join(raw_frame(frame) for frame in frames))
        else:
            for frame in frames:
                send(frame)
        if args.scenario == "hang_after_result":
            time.sleep(60)
        return 7 if args.scenario == "result_nonzero" else 0


if __name__ == "__main__":
    sys.exit(main())
