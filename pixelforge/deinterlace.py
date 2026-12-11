"""Motion-compensated field reconstruction for interlaced sources.

Why not BWDIF/YADIF alone
-------------------------
Those deinterlacers keep one field and *spatially* interpolate the other wherever
anything moves.  Aerial pans and slow camera moves count as "moving" everywhere,
so every frame is rebuilt from a single 50 %-height field: fine horizontal
structure (window rows, siding, text) aliases into diagonal moiré bands and
edges keep a residual comb.  On the representative interlaced clip that cost
~6 VMAF versus simply weaving the fields.

What this does
--------------
For each woven frame the *first* field (in time) is kept untouched.  The
missing lines are rebuilt from the *same-parity* field of the previous and the
current frame (1/60 s before and after), aligned with dense optical flow
(OpenCV DIS) and averaged at the half-way point.  Same-parity flow avoids the
half-line offset that confuses opposite-field matching, and the rebuilt lines
are real samples, so full vertical resolution is recovered.  Scene cuts and
occlusions (where the two aligned fields disagree) fall back to a spatial
estimate from the kept field.

OpenCV is optional: :func:`available` reports whether it can be used; callers
fall back to FFmpeg BWDIF otherwise.
"""

from __future__ import annotations

import numpy as np

try:  # pragma: no cover - import guard
    import cv2  # type: ignore

    _CV2_ERROR: str | None = None
except Exception as exc:  # pragma: no cover - optional dependency
    cv2 = None  # type: ignore
    _CV2_ERROR = str(exc)


def available() -> bool:
    return cv2 is not None


def unavailable_reason() -> str:
    return _CV2_ERROR or ""


class FieldMCDeinterlacer:
    """Stateful per-video deinterlacer.  Call :meth:`process` once per frame, in order.

    ``planes`` are [3, H, W] arrays (Y'CbCr or R'G'B', uint8 or uint16).  Plane 0
    drives motion estimation, so pass luma first when working in Y'CbCr.  The
    output has the same shape/dtype and represents the first field's instant.
    """

    # Mean absolute disagreement (8-bit codes) above which a frame is treated as
    # a scene cut and rebuilt spatially instead of from the neighbouring fields.
    SCENE_CUT_THRESHOLD = 24.0
    # Per-pixel disagreement scale for the occlusion fallback (8-bit codes).
    OCCLUSION_TAU = 90.0

    def __init__(self, top_field_first: bool = True, quality: str = "medium"):
        if cv2 is None:
            raise RuntimeError(f"OpenCV is required for motion-compensated deinterlacing: {_CV2_ERROR}")
        preset = {
            "fast": cv2.DISOPTICAL_FLOW_PRESET_FAST,
            "medium": cv2.DISOPTICAL_FLOW_PRESET_MEDIUM,
        }.get(quality, cv2.DISOPTICAL_FLOW_PRESET_MEDIUM)
        self.top_field_first = bool(top_field_first)
        self._dis = cv2.DISOpticalFlow_create(preset)
        self._previous: np.ndarray | None = None
        self._grid: tuple[np.ndarray, np.ndarray] | None = None

    def reset(self) -> None:
        self._previous = None

    def _spatial(self, kept: np.ndarray) -> np.ndarray:
        """Missing-field estimate from the kept field alone (average of the lines around it)."""
        if self.top_field_first:  # missing line i sits between kept lines i and i+1
            below = np.concatenate([kept[:, 1:], kept[:, -1:]], axis=1)
            return 0.5 * (kept + below)
        above = np.concatenate([kept[:, :1], kept[:, :-1]], axis=1)
        return 0.5 * (kept + above)

    def process(self, planes: np.ndarray) -> np.ndarray:
        source = np.asarray(planes)
        if source.ndim != 3 or source.shape[0] != 3:
            raise ValueError("Expected planar [3, H, W] samples")
        dtype = source.dtype
        peak = 65535.0 if dtype == np.uint16 else 255.0
        to8 = 255.0 / peak
        frame = source.astype(np.float32)
        keep, miss = (0, 1) if self.top_field_first else (1, 0)
        output = frame.copy()
        previous = self._previous
        self._previous = frame
        if previous is None or previous.shape != frame.shape:
            # First frame: nothing earlier to align with; rebuild spatially (no combing).
            output[:, miss::2] = self._spatial(frame[:, keep::2])[:, : frame[:, miss::2].shape[1]]
            return self._finish(output, dtype, peak)

        field_a = previous[:, miss::2]   # missing field, 1/60 s (one field) before the kept field
        field_b = frame[:, miss::2]      # missing field, 1/60 s after
        rows, cols = field_a.shape[1:]
        if self._grid is None or self._grid[0].shape != (rows, cols):
            gy, gx = np.mgrid[0:rows, 0:cols].astype(np.float32)
            self._grid = (gy, gx)
        gy, gx = self._grid
        guide_a = np.clip(field_a[0] * to8, 0, 255).astype(np.uint8)
        guide_b = np.clip(field_b[0] * to8, 0, 255).astype(np.uint8)
        flow = self._dis.calc(guide_a, guide_b, None)
        half_x = flow[..., 0] * 0.5
        half_y = flow[..., 1] * 0.5
        rebuilt = np.empty_like(field_a)
        disagreement = None
        for channel in range(3):
            warped_a = cv2.remap(field_a[channel], gx - half_x, gy - half_y, cv2.INTER_CUBIC,
                                 borderMode=cv2.BORDER_REPLICATE)
            warped_b = cv2.remap(field_b[channel], gx + half_x, gy + half_y, cv2.INTER_CUBIC,
                                 borderMode=cv2.BORDER_REPLICATE)
            rebuilt[channel] = 0.5 * (warped_a + warped_b)
            if channel == 0:
                disagreement = cv2.GaussianBlur(np.abs(warped_a - warped_b) * to8, (5, 5), 1.5)
        spatial = self._spatial(frame[:, keep::2])[:, :rows]
        if float(disagreement.mean()) > self.SCENE_CUT_THRESHOLD:
            rebuilt = spatial
        else:
            confidence = np.exp(-(disagreement / self.OCCLUSION_TAU) ** 2)[None]
            rebuilt = confidence * rebuilt + (1.0 - confidence) * spatial
        output[:, miss::2] = rebuilt
        return self._finish(output, dtype, peak)

    @staticmethod
    def _finish(output: np.ndarray, dtype, peak: float) -> np.ndarray:
        if dtype in (np.uint8, np.uint16):
            return np.clip(np.rint(output), 0, peak).astype(dtype)
        return output


def is_top_field_first(field_order: str) -> bool:
    """FFmpeg field_order -> top field displayed first?

    FFmpeg's names are coded/displayed: 'tt' and 'bt' display the top field
    first; 'bb' and 'tb' display the bottom field first.
    """
    return str(field_order or "").lower() not in {"bb", "tb"}


def parse_idet(stderr: str) -> tuple[int, int, int] | None:
    """Return (tff, bff, progressive) counts from FFmpeg ``idet`` multi-frame stats."""
    import re

    matches = re.findall(r"Multi frame detection:\s*TFF:\s*(\d+)\s*BFF:\s*(\d+)\s*Progressive:\s*(\d+)", stderr)
    if not matches:
        return None
    best = max(matches, key=lambda m: sum(int(x) for x in m))
    return int(best[0]), int(best[1]), int(best[2])


def classify_idet(counts: tuple[int, int, int] | None) -> str | None:
    """'tff', 'bff', 'progressive', or None when idet saw too little to decide."""
    if not counts:
        return None
    tff, bff, progressive = counts
    total = tff + bff + progressive
    if total < 10:
        return None
    if progressive >= 0.75 * total:
        return "progressive"
    return "tff" if tff >= bff else "bff"
