"""Motion-compensated field reconstruction tests (skipped without OpenCV)."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

import numpy as np

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from pixelforge import deinterlace  # noqa: E402


_TEXTURE = None


def _scene(t: float, height: int = 96, width: int = 128) -> np.ndarray:
    """Panning textured scene with fine horizontal window rows (the case BWDIF turns into moire)."""
    global _TEXTURE
    if _TEXTURE is None:
        rng = np.random.default_rng(7)
        noise = rng.random((64, 64)).astype(np.float32)
        _TEXTURE = noise
    y, x = np.mgrid[0:height, 0:width].astype(np.float32)
    xs = x + 1.5 * t          # pan right ~1.5 px per field
    ys = y + 0.25 * t         # slight vertical drift
    # smooth texture (bilinear-sampled noise) gives the flow something to lock on to
    tx, ty = (xs / 6.0) % 63, (ys / 6.0) % 63
    x0, y0 = np.floor(tx).astype(int), np.floor(ty).astype(int)
    fx, fy = tx - x0, ty - y0
    n = _TEXTURE
    texture = (n[y0, x0] * (1 - fx) * (1 - fy) + n[y0, x0 + 1] * fx * (1 - fy)
               + n[y0 + 1, x0] * (1 - fx) * fy + n[y0 + 1, x0 + 1] * fx * fy)
    rows = 0.5 + 0.5 * np.cos(ys * 2 * np.pi / 5.0)     # window rows close to the field Nyquist
    luma = 30 + 120 * texture + 70 * rows
    planes = np.stack([luma, np.full_like(luma, 128), np.full_like(luma, 128)])
    return np.clip(planes, 0, 255)


def _interlace(t_top: float, t_bottom: float) -> np.ndarray:
    frame = _scene(t_top).copy()
    frame[:, 1::2] = _scene(t_bottom)[:, 1::2]
    return np.rint(frame).astype(np.uint8)


def _psnr(a: np.ndarray, b: np.ndarray) -> float:
    mse = float(np.mean((a.astype(np.float64) - b.astype(np.float64)) ** 2))
    return 99.0 if mse == 0 else 10 * np.log10(255.0 ** 2 / mse)


@unittest.skipUnless(deinterlace.available(), "OpenCV not installed")
class FieldReconstructionTests(unittest.TestCase):
    def test_rebuilds_missing_field_better_than_spatial_interpolation(self) -> None:
        tff = deinterlace.FieldMCDeinterlacer(top_field_first=True)
        mc_scores, spatial_scores = [], []
        for k in range(8):
            woven = _interlace(2 * k, 2 * k + 1)
            out = tff.process(woven)
            truth = _scene(2 * k)
            spatial = woven.astype(np.float32).copy()
            spatial[:, 1::2] = tff._spatial(woven[:, 0::2].astype(np.float32))
            if k >= 2:
                mc_scores.append(_psnr(out[0, 8:-8, 8:-8], truth[0, 8:-8, 8:-8]))
                spatial_scores.append(_psnr(spatial[0, 8:-8, 8:-8], truth[0, 8:-8, 8:-8]))
            self.assertEqual(out.dtype, np.uint8)
            np.testing.assert_array_equal(out[:, 0::2], woven[:, 0::2])  # kept field is untouched
        self.assertGreater(np.mean(mc_scores), np.mean(spatial_scores) + 3.0)

    def test_bottom_field_first_keeps_bottom_field(self) -> None:
        bff = deinterlace.FieldMCDeinterlacer(top_field_first=False)
        for k in range(3):
            woven = _interlace(2 * k + 1, 2 * k)
            out = bff.process(woven)
            np.testing.assert_array_equal(out[:, 1::2], woven[:, 1::2])

    def test_scene_cut_falls_back_to_spatial(self) -> None:
        d = deinterlace.FieldMCDeinterlacer(top_field_first=True)
        d.process(_interlace(0, 1))
        cut = np.full((3, 96, 128), 128, np.uint8)
        cut[0] = 30
        out = d.process(cut)
        self.assertLess(float(np.abs(out[0].astype(np.int16) - 30).max()), 2)

    def test_sixteen_bit_samples_survive(self) -> None:
        d = deinterlace.FieldMCDeinterlacer(top_field_first=True)
        frame = (_interlace(0, 1).astype(np.uint16) << 8)
        out = d.process(frame)
        self.assertEqual(out.dtype, np.uint16)


class FieldOrderTests(unittest.TestCase):
    def test_ffmpeg_field_order_names(self) -> None:
        self.assertTrue(deinterlace.is_top_field_first("tt"))
        self.assertTrue(deinterlace.is_top_field_first("bt"))
        self.assertFalse(deinterlace.is_top_field_first("bb"))
        self.assertFalse(deinterlace.is_top_field_first("tb"))

    def test_idet_parsing_and_classification(self) -> None:
        stderr = (
            "[Parsed_idet_0 @ 0x1] Multi frame detection: TFF:   0 BFF:   0 Progressive:   0 Undetermined:   0\n"
            "[Parsed_idet_0 @ 0x2] Multi frame detection: TFF:   3 BFF:  80 Progressive:   2 Undetermined:   5\n"
        )
        counts = deinterlace.parse_idet(stderr)
        self.assertEqual(counts, (3, 80, 2))
        self.assertEqual(deinterlace.classify_idet(counts), "bff")
        self.assertEqual(deinterlace.classify_idet((1, 0, 90)), "progressive")
        self.assertIsNone(deinterlace.classify_idet((1, 1, 1)))


if __name__ == "__main__":
    unittest.main()
