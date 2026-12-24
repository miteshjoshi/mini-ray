from pathlib import Path
import sys
import tempfile
import os
import unittest
from unittest.mock import patch

# The fake vllm package stands in for the real library; see fakes/vllm/__init__.py.
sys.path.insert(0, str(Path(__file__).with_name("fakes")))

import vllm as fake_vllm  # noqa: E402

from mini_ray_worker.engines import (  # noqa: E402
    ENGINES, EngineUnavailable, RequestError, create_engine, parse_options)


def run(engine, prompt, max_tokens=16, request_id="r1"):
    stream = engine.generate(request_id, prompt, max_tokens)
    chunks = []
    while True:
        try:
            chunks.append(next(stream))
        except StopIteration as stop:
            return chunks, stop.value


class DiagnosticTests(unittest.TestCase):
    def test_utf8_byte_limits(self):
        from mini_ray_worker.engines.base import short_message, utf8_prefix

        self.assertEqual(utf8_prefix("a" + "界" * 50, 128), "a" + "界" * 42)
        self.assertEqual(utf8_prefix("é" * 2049, 4096), "é" * 2048)
        self.assertLessEqual(len(short_message(ValueError("界" * 4096)).encode()), 4000)


class ParseOptionsTest(unittest.TestCase):
    def test_json_values_and_strings(self):
        self.assertEqual(
            parse_options(["gpu_memory_utilization=0.85", "enforce_eager=true",
                           "dtype=bfloat16", "max_model_len=8192"]),
            {"gpu_memory_utilization": 0.85, "enforce_eager": True, "dtype": "bfloat16",
             "max_model_len": 8192})

    def test_rejects_missing_equals(self):
        with self.assertRaises(ValueError):
            parse_options(["oops"])


class RegistryTest(unittest.TestCase):
    def test_known_engines(self):
        self.assertIn("vllm", ENGINES)
        self.assertIn("fixture", ENGINES)

    def test_unknown_engine_lists_known(self):
        with self.assertRaisesRegex(ValueError, "fixture"):
            create_engine("nope")


class FixtureEngineTest(unittest.TestCase):
    def test_counts_and_truncation(self):
        engine = create_engine("fixture")
        engine.load("m")
        chunks, finish = run(engine, "a b c d", max_tokens=3)
        self.assertEqual("".join(chunks), "a b c")
        self.assertEqual((finish.reason, finish.prompt_tokens, finish.completion_tokens),
                         ("length", 4, 3))


class VllmEngineTest(unittest.TestCase):
    def setUp(self):
        self.cwd = os.getcwd()
        self.tmp = tempfile.TemporaryDirectory()
        os.chdir(self.tmp.name)
        fake_vllm.ABORTED.clear()
        self.engine = create_engine("vllm", {"gpu_memory_utilization": 0.5},
                                    {"temperature": 0})
        self.engine.load("tiny-model")

    def tearDown(self):
        self.engine.shutdown()
        os.chdir(self.cwd)
        self.tmp.cleanup()

    def test_streams_deltas_with_engine_token_counts(self):
        chunks, finish = run(self.engine, "one two three four five six")
        self.assertEqual("".join(chunks), "one two three four five six")
        self.assertTrue(all(chunks), "empty deltas are never yielded")
        # Step 2 carried two tokens and step 3 carried a token with no text yet,
        # so there are fewer chunks than tokens.
        self.assertLess(len(chunks), finish.completion_tokens)
        self.assertEqual((finish.reason, finish.prompt_tokens, finish.completion_tokens),
                         ("stop", 6, 6))

    def test_max_tokens_and_sampling_args_reach_vllm(self):
        chunks, finish = run(self.engine, "a b c d e", max_tokens=2)
        self.assertEqual("".join(chunks), "a b")
        self.assertEqual(finish.reason, "length")
        self.assertEqual(fake_vllm.LAST_SAMPLING, {"temperature": 0, "max_tokens": 2})

    def test_engine_args_reach_vllm(self):
        state = Path("vllm_fake_state.json").read_text()
        self.assertIn('"gpu_memory_utilization": 0.5', state)
        self.assertIn('"model": "tiny-model"', state)

    def test_prompt_too_long_is_a_request_error(self):
        with self.assertRaises(RequestError) as caught:
            run(self.engine, "too-long prompt")
        self.assertEqual(caught.exception.code, "invalid_request")
        # The replica keeps serving.
        self.assertEqual("".join(run(self.engine, "fine")[0]), "fine")

    def test_aborted_stream_is_a_request_error(self):
        with self.assertRaises(RequestError) as caught:
            run(self.engine, "abort this request now")
        self.assertEqual(caught.exception.code, "engine_abort")

    def test_engine_crash_is_fatal(self):
        with self.assertRaises(fake_vllm.EngineDeadError):
            run(self.engine, "boom")

    def test_recoverable_errors_leave_engine_usable(self):
        for prompt, code in (("legacy-invalid prompt", "invalid_request"),
                             ("reject request", "engine_busy"),
                             ("token-limit request", "engine_busy"),
                             ("generation-failed request", "generation_failed"),
                             ("generation-error request", "generation_failed")):
            with self.subTest(prompt=prompt):
                with self.assertRaises(RequestError) as caught:
                    run(self.engine, prompt)
                self.assertEqual(caught.exception.code, code)
                self.assertEqual("".join(run(self.engine, "still usable")[0]), "still usable")

    def test_sampling_validation_is_a_request_error(self):
        self.engine.sampling_args["temperature"] = -1
        with self.assertRaises(RequestError) as caught:
            run(self.engine, "hello")
        self.assertEqual(caught.exception.code, "invalid_request")
        self.engine.sampling_args["temperature"] = 0
        self.assertEqual("".join(run(self.engine, "fine")[0]), "fine")

    def test_engine_fault_is_not_an_admission_error(self):
        with self.assertRaises(fake_vllm.EngineFaultedError):
            run(self.engine, "engine-faulted")

    def test_legacy_version_without_exception_modules(self):
        engine = create_engine("vllm")

        def missing_module(name):
            raise ModuleNotFoundError("legacy version has no typed errors", name=name)

        try:
            with patch("mini_ray_worker.engines.vllm_engine.importlib.import_module",
                       side_effect=missing_module):
                engine.load("legacy-model")
            with self.assertRaises(RequestError) as caught:
                run(engine, "legacy-invalid prompt")
            self.assertEqual(caught.exception.code, "invalid_request")
            self.assertEqual("".join(run(engine, "fine")[0]), "fine")
        finally:
            engine.shutdown()

    def test_shutdown_releases_engine_loop(self):
        loop = self.engine._loop
        self.engine.shutdown()
        self.assertTrue(loop.is_closed())

    def test_closing_stream_early_aborts_request(self):
        stream = self.engine.generate("early", "slow a b c d e f", 16)
        next(stream)
        stream.close()
        self.assertIn("early", fake_vllm.ABORTED)

    def test_max_tokens_in_sampling_args_is_rejected(self):
        engine = create_engine("vllm", {}, {"max_tokens": 5})
        with self.assertRaises(ValueError):
            engine.load("m")


class VllmMissingTest(unittest.TestCase):
    def test_missing_library_is_engine_unavailable(self):
        saved = sys.modules.pop("vllm")
        sys.modules["vllm"] = None  # makes `import vllm` raise ImportError
        try:
            with self.assertRaises(EngineUnavailable):
                create_engine("vllm").load("m")
        finally:
            sys.modules["vllm"] = saved


if __name__ == "__main__":
    unittest.main()
