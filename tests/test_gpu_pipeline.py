"""Unit tests for the v1.0.23 tiered GPU pipeline, async streaming, and OTP billing."""

from __future__ import annotations

import json
from pathlib import Path
from threading import Event
import time
import types
import unittest
from unittest.mock import patch

import numpy as np

from pixelforge.billing_client import DEFAULT_KNIGHT_API, KnightAccountClient
from pixelforge.media import MediaProperties, video_decode_hwaccel_args
from pixelforge.nvidia import build_restore_worker_args, build_vsr_worker_args
from pixelforge.onnx_upscale import (
    OnnxUpscaler,
    RestoreUpscaler,
    select_execution_providers,
    select_optimal_tile_size,
)
from pixelforge.streaming import STREAM_PIPE_BUFSIZE, run_streaming_pipeline


class _FakeSessionOptions:
    def __init__(self) -> None:
        self.enable_mem_pattern = None
        self.execution_mode = None


class _FakeExecutionMode:
    ORT_SEQUENTIAL = "ORT_SEQUENTIAL"
    ORT_PARALLEL = "ORT_PARALLEL"


def _fake_ort(providers: list[str]):
    return types.SimpleNamespace(
        get_available_providers=lambda: list(providers),
        SessionOptions=_FakeSessionOptions,
        ExecutionMode=_FakeExecutionMode,
    )


class ProviderAndTilingTests(unittest.TestCase):
    def test_select_execution_providers_priority_trt_cuda_dml_cpu(self) -> None:
        ort = _fake_ort([
            "TensorrtExecutionProvider",
            "CUDAExecutionProvider",
            "DmlExecutionProvider",
            "CPUExecutionProvider",
        ])
        providers, options = select_execution_providers(ort, prefer_cuda=True)
        self.assertIsInstance(providers[0], tuple)
        self.assertEqual(providers[0][0], "TensorrtExecutionProvider")
        self.assertTrue(providers[0][1]["trt_fp16_enable"])
        self.assertTrue(providers[0][1]["trt_engine_cache_enable"])
        self.assertIn("trt-cache", providers[0][1]["trt_engine_cache_path"])
        self.assertEqual(providers[1], "CUDAExecutionProvider")
        self.assertEqual(providers[2], "DmlExecutionProvider")
        self.assertEqual(providers[3], "CPUExecutionProvider")
        self.assertTrue(options.enable_mem_pattern)

    def test_select_execution_providers_cuda_only(self) -> None:
        ort = _fake_ort(["CUDAExecutionProvider", "CPUExecutionProvider"])
        providers, options = select_execution_providers(ort, prefer_cuda=True)
        self.assertEqual(providers, ["CUDAExecutionProvider", "CPUExecutionProvider"])
        self.assertTrue(options.enable_mem_pattern)

    def test_select_execution_providers_dml_fallback(self) -> None:
        ort = _fake_ort(["CUDAExecutionProvider", "DmlExecutionProvider", "CPUExecutionProvider"])
        providers, options = select_execution_providers(ort, prefer_cuda=False)
        self.assertEqual(providers, ["DmlExecutionProvider", "CPUExecutionProvider"])
        self.assertFalse(options.enable_mem_pattern)
        self.assertEqual(options.execution_mode, "ORT_SEQUENTIAL")

    def test_select_execution_providers_cpu_only(self) -> None:
        ort = _fake_ort(["CPUExecutionProvider"])
        providers, _options = select_execution_providers(ort, prefer_cuda=True)
        self.assertEqual(providers, ["CPUExecutionProvider"])

    def test_select_optimal_tile_size_tiers(self) -> None:
        self.assertEqual(select_optimal_tile_size(16384, 4, "CUDAExecutionProvider"), 512)
        self.assertEqual(select_optimal_tile_size(12288, 2, "DmlExecutionProvider"), 640)
        self.assertEqual(select_optimal_tile_size(8192, 4, "DmlExecutionProvider"), 384)
        self.assertEqual(select_optimal_tile_size(4096, 4, "DmlExecutionProvider"), 256)
        self.assertEqual(select_optimal_tile_size(16384, 4, "CPUExecutionProvider", default_tile=256), 256)
        self.assertEqual(select_optimal_tile_size(0, 4, "DmlExecutionProvider", default_tile=256), 256)


class OomTileHalvingTests(unittest.TestCase):
    def test_onnx_upscaler_oom_halves_tile_size_and_succeeds(self) -> None:
        upscaler = object.__new__(OnnxUpscaler)
        upscaler.np = np
        upscaler.scale = 2
        upscaler.tile_size = 512
        upscaler.context = 16
        seen_shapes: list[tuple[int, int]] = []

        def fake_infer(tile, *, peak_value=255.0, output_dtype=None):
            h, w = tile.shape[:2]
            seen_shapes.append((h, w))
            if max(h, w) > 300:
                raise RuntimeError("DirectML E_OUTOFMEMORY (0x8007000e)")
            return np.zeros((h * 2, w * 2, 3), dtype=output_dtype or np.uint8)

        upscaler._infer_tile = fake_infer
        src = np.zeros((320, 320, 3), dtype=np.uint8)
        out = upscaler.upscale_array(src)
        self.assertEqual(out.shape, (640, 640, 3))
        self.assertEqual(upscaler.tile_size, 256)
        self.assertGreaterEqual(len(seen_shapes), 2)

    def test_restore_upscaler_oom_halves_tile_and_preserves_context(self) -> None:
        upscaler = object.__new__(RestoreUpscaler)
        upscaler.np = np
        upscaler.scale = 2
        upscaler.tile_size = 512
        upscaler.context = 24
        seen_widths: list[int] = []

        def fake_infer(rgb, yuv, params):
            _, h, w = rgb.shape
            seen_widths.append(w)
            if w > 320:
                raise RuntimeError("CUDA out of memory while allocating BFCArena")
            return np.zeros((3, h * 2, w * 2), dtype=np.float32)

        upscaler._infer = fake_infer
        planes = np.full((3, 300, 360), 128, dtype=np.uint8)
        out = upscaler.process(planes, matrix="bt709", detail=1.0, chroma_mix=0.5)
        self.assertEqual(out.shape, (3, 600, 720))
        self.assertEqual(upscaler.tile_size, 256)
        self.assertEqual(upscaler.context, 24)
        # First retry tile width should be 256 + context(24) = 280
        self.assertIn(280, seen_widths)

    def test_oom_at_floor_128_raises(self) -> None:
        upscaler = object.__new__(OnnxUpscaler)
        upscaler.np = np
        upscaler.scale = 2
        upscaler.tile_size = 128
        upscaler.context = 16
        upscaler._infer_tile = lambda *a, **kw: (_ for _ in ()).throw(MemoryError("OOM"))
        with self.assertRaises(MemoryError):
            upscaler.upscale_array(np.zeros((128, 128, 3), dtype=np.uint8))


class HwaccelDecodeArgsTests(unittest.TestCase):
    @staticmethod
    def _props(codec: str) -> MediaProperties:
        return MediaProperties(
            width=1920,
            height=1080,
            pix_fmt="yuv420p",
            color_space="bt709",
            color_transfer="bt709",
            color_primaries="bt709",
            video_codec=codec,
            audio_streams=1,
            subtitle_streams=0,
            attachment_streams=0,
            chapters=0,
        )

    def test_cuda_hwaccel_for_supported_codecs(self) -> None:
        for codec in ("h264", "hevc", "av1", "vp9", "mpeg2video"):
            self.assertEqual(
                video_decode_hwaccel_args(self._props(codec), {"cuda", "d3d11va"}, prefer_hardware=True),
                ["-hwaccel", "cuda"],
            )

    def test_cpu_fallback_when_disabled_or_unsupported(self) -> None:
        self.assertEqual(video_decode_hwaccel_args(self._props("h264"), {"cuda"}, prefer_hardware=False), [])
        self.assertEqual(video_decode_hwaccel_args(self._props("h264"), {"d3d11va"}, prefer_hardware=True), [])
        self.assertEqual(video_decode_hwaccel_args(self._props("prores"), {"cuda"}, prefer_hardware=True), [])


class StreamingPipelineTests(unittest.TestCase):
    def test_3stage_streaming_preserves_order(self) -> None:
        self.assertEqual(STREAM_PIPE_BUFSIZE, 4 * 1024 * 1024)
        items = iter(range(12))
        encoded: list[int] = []
        done_counts: list[int] = []

        count = run_streaming_pipeline(
            decode_frame=lambda: next(items, None),
            infer_frame=lambda x: x * 10,
            encode_frame=encoded.append,
            queue_size=3,
            on_frame_done=done_counts.append,
        )
        self.assertEqual(count, 12)
        self.assertEqual(encoded, [i * 10 for i in range(12)])
        self.assertEqual(done_counts, list(range(1, 13)))

    def test_streaming_propagates_infer_error_and_calls_abort(self) -> None:
        items = iter(range(50))
        aborted = Event()

        def infer(x: int) -> int:
            if x == 3:
                raise ValueError("simulated GPU fault")
            return x

        with self.assertRaisesRegex(ValueError, "simulated GPU fault"):
            run_streaming_pipeline(
                decode_frame=lambda: next(items, None),
                infer_frame=infer,
                encode_frame=lambda _x: None,
                queue_size=3,
                on_abort=aborted.set,
            )
        self.assertTrue(aborted.is_set())

    def test_streaming_cancellation_via_stop_event(self) -> None:
        stop = Event()
        counter = {"n": 0}

        def decode():
            counter["n"] += 1
            if counter["n"] >= 4:
                stop.set()
            time.sleep(0.005)
            return counter["n"]

        with self.assertRaisesRegex(RuntimeError, "Canceled by user"):
            run_streaming_pipeline(
                decode_frame=decode,
                infer_frame=lambda x: x,
                encode_frame=lambda _x: None,
                stop_event=stop,
                queue_size=3,
            )


class BillingOtpAndWorkerArgsTests(unittest.TestCase):
    def test_billing_client_otp_methods_and_default_endpoint(self) -> None:
        client = KnightAccountClient(DEFAULT_KNIGHT_API, "machine-1", "1.0.23")
        self.assertEqual(client.endpoint, "https://knightlogics.com/api/pixelforge-license")

        captured: list[dict] = []

        class _Resp:
            def __init__(self, payload: dict) -> None:
                self._raw = json.dumps(payload).encode("utf-8")

            def read(self) -> bytes:
                return self._raw

            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

        def fake_urlopen(req, timeout=20):
            body = json.loads(req.data.decode("utf-8"))
            captured.append(body)
            if body["action"] == "request_code":
                return _Resp({"ok": True, "email_sent": True, "expires_in_seconds": 600})
            return _Resp({"ok": True, "token": "kla_test_token"})

        with patch("pixelforge.billing_client.urlopen", side_effect=fake_urlopen):
            r1 = client.request_code("  User@Example.COM ")
            r2 = client.verify_code("  User@Example.COM ", " 123456 ")

        self.assertTrue(r1["ok"])
        self.assertEqual(r2["token"], "kla_test_token")
        self.assertEqual(captured[0]["action"], "request_code")
        self.assertEqual(captured[0]["email"], "user@example.com")
        self.assertEqual(captured[1]["action"], "verify_code")
        self.assertEqual(captured[1]["email"], "user@example.com")
        self.assertEqual(captured[1]["code"], "123456")

    def test_worker_arg_builders(self) -> None:
        restore_args = build_restore_worker_args(
            Path("onnx-models/restore/restore-general-x4.onnx"),
            640,
            360,
            matrix="bt709",
            detail=1.25,
            chroma_mix=0.5,
            tile_size=512,
            high_bit=True,
        )
        self.assertIn("--mode", restore_args)
        self.assertIn("restore", restore_args)
        self.assertIn("--high-bit", restore_args)
        self.assertIn("1", restore_args)

        vsr_args = build_vsr_worker_args(
            640,
            360,
            1280,
            720,
            "ultra",
            fuse_head=Path("onnx-models/restore/fidelity_head_nvidia_x2.onnx"),
            matrix="bt709",
        )
        self.assertIn("--fuse-head", vsr_args)


if __name__ == "__main__":
    unittest.main()
