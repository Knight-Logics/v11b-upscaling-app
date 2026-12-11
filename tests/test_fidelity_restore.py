"""Fidelity-restore engine tests (CPU-safe; DirectML is used when present)."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

import numpy as np

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from pixelforge.fidelity import gaussian_blur, matrix_for, rgb_to_yuv, yuv_to_rgb  # noqa: E402
from pixelforge.onnx_upscale import NORM_8BIT, NORM_16BIT, RESTORE_CATALOG, RestoreUpscaler  # noqa: E402
from pixelforge.presets import MODEL_NATIVE_SCALES, get_profile_preset  # noqa: E402
from pixelforge.quality import is_precision_safe  # noqa: E402

ONNX_DIR = ROOT / "onnx-models"


class ColourMathTests(unittest.TestCase):
    def test_round_trip_is_exact_for_every_matrix(self) -> None:
        rng = np.random.default_rng(1)
        rgb = rng.random((16, 24, 3)).astype(np.float32)
        for matrix in ("bt601", "bt709", "bt2020"):
            for peak in (NORM_8BIT, NORM_16BIT):
                y, u, v = rgb_to_yuv(rgb, matrix=matrix, peak=peak)
                back = yuv_to_rgb(y, u, v, matrix=matrix, peak=peak)
                self.assertLess(float(np.abs(back - rgb).max()), 1e-4)

    def test_untagged_sources_use_ffmpeg_default_matrix(self) -> None:
        self.assertEqual(matrix_for(""), "bt601")
        self.assertEqual(matrix_for("unknown"), "bt601")
        self.assertEqual(matrix_for("bt709"), "bt709")
        self.assertEqual(matrix_for("bt2020nc"), "bt2020")

    def test_blur_preserves_mean(self) -> None:
        plane = np.random.default_rng(2).random((64, 80)).astype(np.float32)
        for sigma in (1.0, 2.0, 4.0):
            self.assertAlmostEqual(float(gaussian_blur(plane, sigma).mean()), float(plane.mean()), places=2)


@unittest.skipUnless(RESTORE_CATALOG, "no restore models registered")
class RestoreEngineTests(unittest.TestCase):
    def _runner(self, key: str) -> RestoreUpscaler:
        model = RESTORE_CATALOG[key]
        path = ONNX_DIR / model.filename
        if not path.is_file():
            self.skipTest(f"{path.name} not present")
        return RestoreUpscaler(path, model.scale, tile_size=48, context=model.context)

    def test_catalog_files_exist_and_scales_are_native(self) -> None:
        for key, model in RESTORE_CATALOG.items():
            self.assertTrue((ONNX_DIR / model.filename).is_file(), model.filename)
            self.assertIn(model.scale, MODEL_NATIVE_SCALES[key])
            self.assertTrue(is_precision_safe(key))

    def test_tone_is_anchored_to_the_source(self) -> None:
        key = next(iter(RESTORE_CATALOG))
        runner = self._runner(key)
        rng = np.random.default_rng(3)
        y = np.full((40, 56), 120, np.uint8)
        y[:, :28] = 60
        y = np.clip(y.astype(np.int16) + rng.integers(-6, 7, y.shape), 16, 235).astype(np.uint8)
        planes = np.stack([y, np.full_like(y, 128), np.full_like(y, 128)])
        out = runner.process(planes, matrix="bt709", detail=1.0, chroma_mix=0.5)
        scale = RESTORE_CATALOG[key].scale
        self.assertEqual(out.shape, (3, 40 * scale, 56 * scale))
        self.assertEqual(out.dtype, np.uint16)
        mean_out = float(out[0].mean()) / 256.0
        self.assertAlmostEqual(mean_out, float(y.mean()), delta=1.0)

    def test_super_whites_survive(self) -> None:
        """Values above 235 are clipped by any RGB round trip; the Y'CbCr path keeps them."""
        key = next(iter(RESTORE_CATALOG))
        runner = self._runner(key)
        y = np.full((32, 32), 245, np.uint8)
        planes = np.stack([y, np.full_like(y, 128), np.full_like(y, 128)])
        out = runner.process(planes, matrix="bt709", detail=1.0, chroma_mix=0.5)
        self.assertGreater(float(out[0].mean()) / 256.0, 240.0)

    def test_16bit_input_keeps_precision(self) -> None:
        key = next(iter(RESTORE_CATALOG))
        runner = self._runner(key)
        y = (np.linspace(64, 940, 32 * 32).reshape(32, 32) * 64).astype(np.uint16)  # 10-bit ramp in 16-bit
        planes = np.stack([y, np.full_like(y, 512 * 64), np.full_like(y, 512 * 64)])
        out = runner.process(planes, matrix="bt2020", detail=1.0, chroma_mix=0.5)
        self.assertGreater(len(np.unique(out[0])), 1024)


class RestoreProfileTests(unittest.TestCase):
    def test_quality_profiles_use_fidelity_restore_when_available(self) -> None:
        if not RESTORE_CATALOG:
            self.skipTest("no restore models registered")
        for content in ("live", "animation", "restore"):
            for speed in ("balanced", "quality"):
                preset = get_profile_preset(speed, content)
                self.assertIn(preset["model"], RESTORE_CATALOG, f"{speed}/{content}")
                self.assertFalse(preset["enable_sharpen"])
                self.assertFalse(preset["enable_color"])


if __name__ == "__main__":
    unittest.main()
