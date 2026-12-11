"""Fidelity-anchored detail fusion for PixelForge AI.

Why this exists
---------------
Generative upscalers (Real-ESRGAN, SwinIR-GAN, SPAN ...) recover texture well,
but on compressed video they also drift: tones shift by a code value or two,
block edges get "restored" as if they were real detail, and super-whites/blacks
are clipped because the model only sees 0..1 RGB.  A plain Lanczos resize has
none of those problems but recovers no detail.  This module combines the two in
YUV space with explicit, version-independent colour math:

* low frequencies (tone, colour, large shapes) come from the source, upsampled
  without clipping, so the output never drifts from the original grade;
* mid/high frequencies (texture, edges) come from the AI model, scaled by a
  per-profile ``detail`` strength;
* an optional temporal stabiliser re-uses the previous frame's AI detail where
  the *source* did not change, which removes GAN shimmer on static areas.

Everything is NumPy + Pillow so it ships in the existing Windows bundle and
works for both the 8-bit and the 16-bit (RGB48/HDR-safe) streaming paths.
"""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np

# Kr, Kb luma coefficients per matrix.  "bt601" also covers smpte170m/bt470bg.
_MATRICES: dict[str, tuple[float, float]] = {
    "bt709": (0.2126, 0.0722),
    "bt601": (0.299, 0.114),
    "bt2020": (0.2627, 0.0593),
}
_MATRIX_ALIASES = {
    "bt709": "bt709",
    "smpte170m": "bt601",
    "bt470bg": "bt601",
    "bt601": "bt601",
    "fcc": "bt601",
    "bt2020nc": "bt2020",
    "bt2020c": "bt2020",
    "bt2020": "bt2020",
}


def matrix_for(color_space: str) -> str:
    """Map an ffprobe ``color_space`` to the matrix FFmpeg will actually use.

    Untagged SD/HD material is decoded by FFmpeg with BT.601 coefficients, so
    the pipeline must use the same default to stay consistent with players and
    with the source's own encode.
    """
    return _MATRIX_ALIASES.get(str(color_space or "").strip().lower(), "bt601")


def _coefficients(matrix: str) -> tuple[float, float, float]:
    kr, kb = _MATRICES[matrix]
    return kr, 1.0 - kr - kb, kb


def yuv_to_rgb(y: np.ndarray, u: np.ndarray, v: np.ndarray, *, matrix: str, peak: float) -> np.ndarray:
    """Limited-range Y'CbCr code values -> normalised R'G'B' (float32, unclipped)."""
    kr, kg, kb = _coefficients(matrix)
    scale = peak / 255.0
    yn = (y.astype(np.float32) - 16.0 * scale) / (219.0 * scale)
    cb = (u.astype(np.float32) - 128.0 * scale) / (224.0 * scale)
    cr = (v.astype(np.float32) - 128.0 * scale) / (224.0 * scale)
    r = yn + 2.0 * (1.0 - kr) * cr
    b = yn + 2.0 * (1.0 - kb) * cb
    g = (yn - kr * r - kb * b) / kg
    return np.stack((r, g, b), axis=-1)


def rgb_to_yuv(rgb: np.ndarray, *, matrix: str, peak: float) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Normalised R'G'B' -> limited-range Y'CbCr code values (float32)."""
    kr, kg, kb = _coefficients(matrix)
    scale = peak / 255.0
    r, g, b = rgb[..., 0], rgb[..., 1], rgb[..., 2]
    yn = kr * r + kg * g + kb * b
    cb = (b - yn) / (2.0 * (1.0 - kb))
    cr = (r - yn) / (2.0 * (1.0 - kr))
    return (
        (16.0 + 219.0 * yn) * scale,
        (128.0 + 224.0 * cb) * scale,
        (128.0 + 224.0 * cr) * scale,
    )


def _box_blur_axis(plane: np.ndarray, radius: int, axis: int) -> np.ndarray:
    if radius <= 0:
        return plane
    pad = [(0, 0)] * plane.ndim
    pad[axis] = (radius + 1, radius)
    padded = np.pad(plane, pad, mode="edge")
    csum = np.cumsum(padded, axis=axis, dtype=np.float64)
    size = plane.shape[axis]
    hi = np.take(csum, np.arange(2 * radius + 1, 2 * radius + 1 + size), axis=axis)
    lo = np.take(csum, np.arange(0, size), axis=axis)
    return ((hi - lo) / (2 * radius + 1)).astype(np.float32)


def _gaussian_axis(plane: np.ndarray, sigma: float, axis: int) -> np.ndarray:
    radius = max(1, int(np.ceil(3.0 * sigma)))
    taps = np.exp(-0.5 * (np.arange(-radius, radius + 1, dtype=np.float32) / sigma) ** 2)
    taps /= taps.sum()
    pad = [(0, 0)] * plane.ndim
    pad[axis] = (radius, radius)
    padded = np.pad(plane, pad, mode="edge")
    size = plane.shape[axis]
    out = np.zeros(plane.shape, dtype=np.float32)
    for offset, weight in enumerate(taps):
        index = [slice(None)] * plane.ndim
        index[axis] = slice(offset, offset + size)
        out += weight * padded[tuple(index)]
    return out


def gaussian_blur(plane: np.ndarray, sigma: float) -> np.ndarray:
    """Gaussian blur: exact separable taps for small sigma, three box passes above."""
    if sigma <= 0.05:
        return plane.astype(np.float32, copy=False)
    if sigma < 3.0:
        out = plane.astype(np.float32, copy=False)
        return _gaussian_axis(_gaussian_axis(out, sigma, 0), sigma, 1)
    # Box widths for three passes approximating the requested sigma (Kovesi).
    ideal = np.sqrt(12.0 * sigma * sigma / 3.0 + 1.0)
    lower = int(np.floor(ideal))
    if lower % 2 == 0:
        lower -= 1
    upper = lower + 2
    m = round((12 * sigma * sigma - 3 * lower * lower - 12 * lower - 9) / (-4 * lower - 4))
    widths = [lower if i < m else upper for i in range(3)]
    out = plane.astype(np.float32, copy=False)
    for width in widths:
        radius = max(0, (width - 1) // 2)
        out = _box_blur_axis(out, radius, 0)
        out = _box_blur_axis(out, radius, 1)
    return out


def resize_plane(plane: np.ndarray, width: int, height: int) -> np.ndarray:
    """Float-precision Lanczos resize of one plane (Pillow mode 'F', no clipping)."""
    from PIL import Image

    if plane.shape[1] == width and plane.shape[0] == height:
        return plane.astype(np.float32, copy=False)
    image = Image.fromarray(np.ascontiguousarray(plane, dtype=np.float32), mode="F")
    return np.asarray(image.resize((int(width), int(height)), Image.Resampling.LANCZOS), dtype=np.float32)


@dataclass(frozen=True)
class FusionSettings:
    """Per-profile strengths.  ``anchor_sigma`` is in *output* pixels."""

    detail: float = 1.0          # 0 = pure Lanczos, 1 = full AI detail
    anchor_sigma: float = 2.0    # larger = AI owns more of the image
    chroma_from_ai: float = 0.5  # 0 = source chroma, 1 = AI chroma
    temporal: float = 0.0        # 0 = off, 0.5 = strong detail stabilisation
    temporal_threshold: float = 3.0  # source change (8-bit luma codes) treated as motion


@dataclass
class _TemporalState:
    source_y: np.ndarray | None = None
    detail_y: np.ndarray | None = None


class DetailFusion:
    """Stateful per-video fusion: call :meth:`fuse` once per frame, in order."""

    def __init__(self, settings: FusionSettings, *, matrix: str, peak: float):
        self.settings = settings
        self.matrix = matrix
        self.peak = float(peak)
        self._state = _TemporalState()

    def reset(self) -> None:
        self._state = _TemporalState()

    def fuse(self, source_yuv: tuple[np.ndarray, np.ndarray, np.ndarray], ai_rgb: np.ndarray,
             out_width: int, out_height: int) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
        """Return (Y, U, V) float32 planes at the output size (4:4:4, code values).

        ``source_yuv`` are the full-resolution source planes (4:4:4, code values);
        ``ai_rgb`` is the model output as normalised RGB float in 0..1 (any size).
        """
        s = self.settings
        sy, su, sv = source_yuv
        base_y = resize_plane(sy, out_width, out_height)
        base_u = resize_plane(su, out_width, out_height)
        base_v = resize_plane(sv, out_width, out_height)

        ai = ai_rgb.astype(np.float32, copy=False)
        if ai.shape[1] != out_width or ai.shape[0] != out_height:
            ai = np.stack([resize_plane(ai[..., c], out_width, out_height) for c in range(3)], axis=-1)
        ay, au, av = rgb_to_yuv(ai, matrix=self.matrix, peak=self.peak)

        # Detail = what the model added beyond its own low frequencies.
        detail = ay - gaussian_blur(ay, s.anchor_sigma)
        anchor = gaussian_blur(base_y, s.anchor_sigma)

        if s.temporal > 0.0:
            detail = self._stabilise(sy, detail, out_width, out_height)

        out_y = anchor + s.detail * detail
        # Keep the source's exact low-frequency luma but let the AI's mid band
        # replace Lanczos ringing: blend in AI low band only where it agrees.
        mix = float(np.clip(s.chroma_from_ai, 0.0, 1.0))
        if mix > 0.0:
            ai_u_low = au - gaussian_blur(au, s.anchor_sigma) + gaussian_blur(base_u, s.anchor_sigma)
            ai_v_low = av - gaussian_blur(av, s.anchor_sigma) + gaussian_blur(base_v, s.anchor_sigma)
            out_u = (1.0 - mix) * base_u + mix * ai_u_low
            out_v = (1.0 - mix) * base_v + mix * ai_v_low
        else:
            out_u, out_v = base_u, base_v
        return out_y, out_u, out_v

    def _stabilise(self, source_y: np.ndarray, detail: np.ndarray, width: int, height: int) -> np.ndarray:
        s = self.settings
        state = self._state
        scale8 = self.peak / 255.0
        if state.source_y is not None and state.detail_y is not None and state.detail_y.shape == detail.shape:
            change = np.abs(gaussian_blur(source_y, 1.0) - gaussian_blur(state.source_y, 1.0)) / scale8
            still = np.clip(1.0 - change / max(0.5, s.temporal_threshold), 0.0, 1.0)
            weight = resize_plane(still, width, height) * float(s.temporal)
            detail = (1.0 - weight) * detail + weight * state.detail_y
        state.source_y = source_y.astype(np.float32, copy=True)
        state.detail_y = detail
        return detail


def to_output_samples(planes: tuple[np.ndarray, np.ndarray, np.ndarray], *, peak: float) -> np.ndarray:
    """Pack fused planes into interleaved uint16 4:4:4 for ``-pix_fmt yuv444p16le`` style input."""
    y, u, v = planes
    scale = 65535.0 / peak
    stacked = np.stack([y, u, v], axis=0) * scale
    return np.clip(np.rint(stacked), 0, 65535).astype("<u2")
