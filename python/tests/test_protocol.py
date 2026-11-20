import io
import json
from pathlib import Path
import struct
import unittest

from mini_ray_worker.protocol import ProtocolError, Session, read_frame, write_frame

ID = "00000000-0000-4000-8000-000000000001"
CORPUS = json.loads(Path(__file__).with_name("wire_cases.json").read_text())


def envelope(kind, payload, sequence=1):
    return {"wire_version": 1, "invocation_id": ID, "sequence": sequence,
            "kind": kind, "payload": payload}


def frame(body):
    return struct.pack(">I", len(body)) + body


class Fragmented(io.BytesIO):
    def read(self, count=-1):
        return super().read(min(count, 1) if count >= 0 else 1)

    def write(self, data):
        return super().write(data[:1])


class ProtocolTests(unittest.TestCase):
    def test_shared_valid_vectors_with_partial_reads_and_writes(self):
        for case in CORPUS["valid"]:
            with self.subTest(case=case["name"]):
                output = Fragmented()
                write_frame(output, case["message"])
                output.seek(0)
                self.assertEqual(read_frame(output), case["message"])
                self.assertIsNone(read_frame(output))

    def test_shared_invalid_vectors(self):
        for case in CORPUS["invalid"]:
            with self.subTest(case=case["name"]):
                with self.assertRaises(ProtocolError) as caught:
                    read_frame(io.BytesIO(frame(case["json"].encode())))
                self.assertNotIn("secret-marker", str(caught.exception))

    def test_multiple_frames_and_clean_eof(self):
        output = io.BytesIO()
        messages = [envelope("ready", {}), envelope("started", {}, 2)]
        for message in messages:
            write_frame(output, message)
        output.seek(0)
        self.assertEqual([read_frame(output), read_frame(output)], messages)
        self.assertIsNone(read_frame(output))

    def test_rejects_lengths_before_body(self):
        for length in (0, 65537, (1 << 32) - 1):
            with self.subTest(length=length), self.assertRaises(ProtocolError):
                read_frame(io.BytesIO(struct.pack(">I", length)))

    def test_exact_frame_limit_accepts_valid_json_with_whitespace(self):
        body = json.dumps(envelope("ready", {})).encode()
        padded = body + b" " * (65536 - len(body))
        self.assertEqual(read_frame(io.BytesIO(frame(padded))), envelope("ready", {}))

    def test_truncated_header_or_body_and_invalid_utf8(self):
        for data in (b"\0", b"\0\0\0", struct.pack(">I", 4) + b"{", frame(b"\xff")):
            with self.subTest(data=data), self.assertRaises(ProtocolError):
                read_frame(io.BytesIO(data))

    def test_nonfinite_output_and_boolean_integer_are_rejected(self):
        for value in (float("nan"), float("inf"), -float("inf"), True):
            output = io.BytesIO()
            with self.subTest(value=value), self.assertRaises(ProtocolError):
                write_frame(output, envelope("metric", {"step": 0, "loss": value}))
            self.assertEqual(output.getvalue(), b"")

    def test_write_zero_progress_fails(self):
        class Stalled:
            def write(self, _data):
                return 0
        with self.assertRaises(ProtocolError):
            write_frame(Stalled(), envelope("ready", {}))

    def test_conversation_and_duplicate_terminal(self):
        parent, child = Session("parent", ID), Session("child", ID)
        messages = [
            (child, parent, "hello", {"token": "a" * 64}),
            (parent, child, "hello_ack", {}),
            (child, parent, "ready", {}),
            (parent, child, "run", {"config": {"learning_rate": 0.01, "steps": 20, "seed": 42}}),
            (child, parent, "started", {}),
            (child, parent, "metric", {"step": 1, "loss": 0.5}),
            (child, parent, "result", {"initial_loss": 3.0, "final_loss": 0.125, "model_file": "model.pt"}),
        ]
        for sender, receiver, kind, payload in messages:
            last = sender.outgoing(kind, payload)
            receiver.incoming(last)
        duplicate = dict(last, sequence=last["sequence"] + 1)
        with self.assertRaises(ProtocolError):
            parent.incoming(duplicate)

    def test_wrong_messages_preserve_session_state(self):
        parent = Session("parent", ID)
        with self.assertRaises(ProtocolError):
            parent.outgoing("ready", {})
        with self.assertRaises(ProtocolError):
            parent.incoming(envelope("started", {}))
        with self.assertRaises(ProtocolError):
            parent.incoming(envelope("hello", {"token": "a" * 64}, 2))
        wrong = envelope("hello", {"token": "a" * 64})
        wrong["invocation_id"] = "00000000-0000-4000-8000-000000000002"
        with self.assertRaises(ProtocolError):
            parent.incoming(wrong)
        parent.incoming(envelope("hello", {"token": "a" * 64}))
        parent.outgoing("hello_ack", {})
        with self.assertRaises(ProtocolError):
            parent.incoming(envelope("ready", {}, 1))
        parent.incoming(envelope("ready", {}, 2))


if __name__ == "__main__":
    unittest.main()
