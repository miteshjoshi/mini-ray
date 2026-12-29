"""Persistent model replica process for mini-ray.

Started by mini-ray-launcher's `Replica::start`. Loads a model once, announces Ready, then
serves Generate requests over the same socket until Shutdown.

    replica_worker.py --socket S --replica-id ID --model M \
        [--engine fixture|vllm] [--engine-arg k=v ...] [--sampling-arg k=v ...]

The engine is selected from engines/ (see engines/__init__.py to add one). `fixture` is a
deterministic echo engine for tests; `vllm` runs a real model through vLLM.
"""

import argparse
from contextlib import closing
import os
from pathlib import Path
import socket
import sys
import time
import traceback

# Direct script execution places this directory on sys.path.
from engines import EngineUnavailable, RequestError, create_engine, parse_options
from engines.base import short_message, utf8_prefix
from serve_protocol import MAX_TOKEN_BYTES, ServeSession, encode_frame, read_frame


class SocketReader:
    def __init__(self, connection):
        self.connection = connection

    def read(self, count):
        return self.connection.recv(count)


def serve(connection, session, engine, model, token):
    def send(kind, payload):
        connection.sendall(encode_frame(session.outgoing(kind, payload)))

    reader = SocketReader(connection)
    send("hello", {"token": token})
    ack = session.incoming(read_frame(reader))
    assert ack["kind"] == "hello_ack"
    started = time.monotonic()
    try:
        engine.load(model)
    except Exception as error:  # noqa: BLE001 - reported to the parent, then exit
        traceback.print_exc()
        code = "engine_unavailable" if isinstance(error, EngineUnavailable) else "model_load_failed"
        send("fatal", {"code": code, "message": short_message(error)})
        return 1
    print(f"replica loaded engine={engine.name} model={model} pid={os.getpid()} "
          f"seconds={time.monotonic() - started:.2f}", flush=True)
    served = 0
    try:
        send("ready", {"model": model})
        while True:
            envelope = read_frame(reader)
            if envelope is None:
                print("replica channel closed by parent", file=sys.stderr, flush=True)
                return 0
            session.incoming(envelope)
            if envelope["kind"] == "shutdown":
                print(f"replica shutting down after {served} requests", flush=True)
                return 0
            request = envelope["payload"]
            request_id = request["request_id"]
            chunks = 0
            try:
                # Close an interrupted generator while the engine can still abort it.
                with closing(engine.generate(request_id, request["prompt"],
                                             request["max_tokens"])) as stream:
                    while True:
                        try:
                            text = next(stream)
                        except StopIteration as stop:
                            finish = stop.value
                            break
                        # Wire v1 requires at least one token per chunk. Splitting a
                        # single oversized token would misreport completion counts.
                        if len(text.encode("utf-8")) > MAX_TOKEN_BYTES:
                            raise RequestError("chunk_too_large", "output exceeds chunk limit")
                        send("token", {"request_id": request_id, "index": chunks, "text": text})
                        chunks += 1
            except RequestError as error:
                code = utf8_prefix(error.code, 128) or "request_failed"
                send("request_failed", {"request_id": request_id, "code": code,
                                        "message": utf8_prefix(error.message, 4096) or code})
                continue
            except (BrokenPipeError, ConnectionResetError):
                raise
            except Exception as error:  # noqa: BLE001
                traceback.print_exc()
                send("fatal", {"code": "engine_failure", "message": short_message(error)})
                return 1
            send("completed", {"request_id": request_id,
                               "prompt_tokens": finish.prompt_tokens,
                               "completion_tokens": finish.completion_tokens,
                               "finish_reason": finish.reason})
            served += 1
    finally:
        try:
            engine.shutdown()
        except Exception:  # noqa: BLE001 - exiting anyway
            traceback.print_exc()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--socket", required=True)
    parser.add_argument("--replica-id", required=True)
    parser.add_argument("--model", required=True)
    parser.add_argument("--engine", default="fixture")
    parser.add_argument("--engine-arg", action="append", default=[],
                        help="key=value passed to the engine constructor (repeatable)")
    parser.add_argument("--sampling-arg", action="append", default=[],
                        help="key=value sampling parameter (repeatable)")
    # Shortcuts for the fixture engine.
    parser.add_argument("--load-seconds", type=float)
    parser.add_argument("--token-delay", type=float)
    parser.add_argument("--scenario", default="success")
    args = parser.parse_args()
    Path("replica.pid").write_text(str(os.getpid()))
    if args.scenario == "exit_before_connect":
        return 5
    token = os.environ.pop("MINIRAY_LAUNCH_TOKEN")
    engine_args = parse_options(args.engine_arg)
    if args.load_seconds is not None:
        engine_args["load_seconds"] = args.load_seconds
    if args.token_delay is not None:
        engine_args["token_delay"] = args.token_delay
    engine = create_engine(args.engine, engine_args, parse_options(args.sampling_arg))
    if args.scenario == "load_failure":
        def fail(_model):
            raise MemoryError("not enough device memory")
        engine.load = fail
    model = args.model
    if args.scenario == "wrong_model":
        model = "some-other-model"
    session = ServeSession(args.replica_id)
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as connection:
        connection.connect(args.socket)
        if args.scenario == "ignore_shutdown":
            original = session.incoming

            def incoming(envelope):
                if envelope["kind"] == "shutdown":
                    time.sleep(3600)
                return original(envelope)
            session.incoming = incoming
        return serve(connection, session, engine, model, token)


if __name__ == "__main__":
    sys.exit(main())
