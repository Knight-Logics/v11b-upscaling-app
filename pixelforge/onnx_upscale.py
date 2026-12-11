"""Local ONNX/DirectML upscaling for modern, redistributable SPAN models.

The implementation deliberately keeps the model runner independent from Tk so it
can be benchmarked and tested.  DirectML is preferred on Windows and the CPU
provider remains a compatibility fallback.
"""

from __future__ import annotations

from dataclasses import dataclass
import os
from pathlib import Path
import tempfile
from threading import Event
from typing import Any, Callable


@dataclass(frozen=True)
class OnnxUpscaleModel:
    key: str
    filename: str
    scale: int
    label: str
    content: str
    license_name: str
    attribution: str
    source_url: str
    sha256: str


MODEL_CATALOG: dict[str, OnnxUpscaleModel] = {
    "span-modern-animation-x2": OnnxUpscaleModel(
        key="span-modern-animation-x2",
        filename="2x_ModernSpanimationV1_fp32_op17.onnx",
        scale=2,
        label="SPAN Modern Animation 2x (DirectML, 2024)",
        content="animation",
        license_name="MIT",
        attribution="ModernSpanimationV1 by TNTwise",
        source_url="https://github.com/TNTwise/Models/releases/tag/2x_ModernSpanimationV1",
        sha256="6cfe12c4c4fa68c60dcd0a33135a052e5a7ff451ea8c2921482661e2858f117c",
    ),
    "span-photo-x4": OnnxUpscaleModel(
        key="span-photo-x4",
        filename="4xSPANkendata_fp32.onnx",
        scale=4,
        label="SPANkendata Photo 4x (DirectML, 2024)",
        content="live",
        license_name="CC-BY-SA-4.0",
        attribution="SPANkendata by Crustaceous D / terrainer",
        source_url="https://github.com/terrainer/AI-Upscaling-Models/tree/main/4xSPANkendata",
        sha256="7478c40953a5902efd785ef1fe8e07a8bb7e7ee9b1977273550813ceefae6348",
    ),
}


@dataclass(frozen=True)
class RestoreModel:
    """A fidelity-fused restore graph (network + detail/tone head in one ONNX file).

    Inputs: ``rgb`` (model input, 0..1), ``yuv`` (source Y'CbCr code/255
    normalisation, unclipped) and ``params`` [detail, chroma_mix, Kr, Kb].
    Output: fused Y'CbCr at ``scale`` x, same normalisation as ``yuv``.
    """

    key: str
    filename: str
    scale: int
    label: str
    content: str
    license_name: str
    attribution: str
    source_url: str
    sha256: str
    detail: float = 1.0
    chroma_mix: float = 0.5
    tile_size: int = 256
    context: int = 24


# Normalisation shared with tools/build_restore_models.py: code values / 255 for
# 8-bit planes and / (255 * 256) for 16-bit planes (FFmpeg's 8->16 bit mapping).
NORM_8BIT = 255.0
NORM_16BIT = 255.0 * 256.0

RESTORE_CATALOG: dict[str, RestoreModel] = {}

# Head-only fusion applied to NVIDIA RTX VSR output (files under onnx-models/).
NVIDIA_FUSION_DETAIL = 1.0
NVIDIA_FUSION_CHROMA_MIX = 0.5


def nvidia_fusion_head_file(source_width: int, source_height: int, output_width: int, output_height: int) -> str | None:
    """Head matching the RTX enlargement (Lanczos x2/x3/x4 base); None for same-size modes."""
    import math

    factor = max(output_width / max(1, source_width), output_height / max(1, source_height))
    if factor <= 1.01:
        return None
    return f"restore/fidelity_head_nvidia_x{min(4, max(2, math.ceil(factor - 1e-6)))}.onnx"


def register_restore_models(models: list[RestoreModel]) -> None:
    for model in models:
        RESTORE_CATALOG[model.key] = model


# Shipping fidelity-restore graphs (built by tools/build_restore_models.py from
# the official Real-ESRGAN weights; anchor sigma is baked into each graph).
register_restore_models([
    RestoreModel(
        key="restore-general-x4",
        filename="restore/restore-general-x4.onnx",
        scale=4,
        label="Fidelity Restore 4x — people/camera (Real-ESRGAN general v3)",
        content="live",
        license_name="BSD-3-Clause",
        attribution="Real-ESRGAN realesr-general-x4v3 by Xintao Wang et al. (Tencent ARC)",
        source_url="https://github.com/xinntao/Real-ESRGAN/releases/tag/v0.2.5.0",
        sha256="3619661a5131e2013ebb487218737fa17dc7c401651cb347ee200faf6fdc0d49",
        detail=1.0,
    ),
    RestoreModel(
        key="restore-natural-x4",
        filename="restore/restore-natural-x4.onnx",
        scale=4,
        label="Fidelity Restore 4x — natural grain/max detail (Real-ESRGAN general-wdn v3)",
        content="live",
        license_name="BSD-3-Clause",
        attribution="Real-ESRGAN realesr-general-wdn-x4v3 by Xintao Wang et al. (Tencent ARC)",
        source_url="https://github.com/xinntao/Real-ESRGAN/releases/tag/v0.2.5.0",
        sha256="3c342224fbf61283300a06846b5acc934f3330dedbf47c529f86dd1b9775b358",
        detail=1.25,
    ),
    RestoreModel(
        key="restore-strong-x4",
        filename="restore/restore-strong-x4.onnx",
        scale=4,
        label="Fidelity Restore 4x — old/compressed sources (Real-ESRGAN general v3, deep rebuild)",
        content="restore",
        license_name="BSD-3-Clause",
        attribution="Real-ESRGAN realesr-general-x4v3 by Xintao Wang et al. (Tencent ARC)",
        source_url="https://github.com/xinntao/Real-ESRGAN/releases/tag/v0.2.5.0",
        sha256="55fba763552a90668dfbc3ea522e551c0712ec8e83d76342411a4a68a38455d7",
        detail=1.0,
    ),
    RestoreModel(
        key="restore-anime-x4",
        filename="restore/restore-anime-x4.onnx",
        scale=4,
        label="Fidelity Restore 4x — anime/game/CG (Real-ESRGAN anime video v3)",
        content="animation",
        license_name="BSD-3-Clause",
        attribution="Real-ESRGAN realesr-animevideov3 by Xintao Wang et al. (Tencent ARC)",
        source_url="https://github.com/xinntao/Real-ESRGAN/releases/tag/v0.2.5.0",
        sha256="32449996ae1472397f8c91cbde9c4e9fc51efb682d4024917dc2fecf08a8b433",
        detail=1.0,
    ),
])


def available_providers() -> list[str]:
    """Return installed ONNX Runtime providers without making import mandatory."""
    try:
        import onnxruntime as ort
    except ImportError:
        return []
    return list(ort.get_available_providers())


_OOM_MARKERS: tuple[str, ...] = (
    "out of memory",
    "oom",
    "e_outofmemory",
    "8007000e",
    "887a0005",
    "bad_alloc",
    "failed to allocate",
    "cudaerroroutofmemory",
    "bfcarena",
)


def _is_oom_error(exc: BaseException) -> bool:
    if isinstance(exc, MemoryError):
        return True
    message = str(exc or "").lower()
    return any(marker in message for marker in _OOM_MARKERS)


def _preload_nvidia_dlls(ort_module: Any) -> None:
    """Allow pip-installed NVIDIA CUDA/cuDNN wheels to be discovered by ORT on Windows."""
    preload = getattr(ort_module, "preload_dlls", None)
    if callable(preload):
        try:
            preload()
        except Exception:
            pass


def select_execution_providers(
    ort_module: Any,
    prefer_cuda: bool = True,
    *,
    allow_tensorrt: bool = True,
) -> tuple[list[Any], Any]:
    """Select ordered ONNX Runtime execution providers and matching SessionOptions.

    Priority when ``prefer_cuda=True``:
      1. TensorrtExecutionProvider (FP16 + persistent engine cache, when ``allow_tensorrt=True``)
      2. CUDAExecutionProvider (``enable_mem_pattern=True``)
      3. DmlExecutionProvider (``enable_mem_pattern=False``, ``ORT_SEQUENTIAL``)
      4. CPUExecutionProvider
    """
    installed = set(ort_module.get_available_providers())
    options = ort_module.SessionOptions()
    providers: list[Any] = []

    use_trt = bool(prefer_cuda and allow_tensorrt and "TensorrtExecutionProvider" in installed)
    use_cuda_family = bool(
        prefer_cuda and (use_trt or "CUDAExecutionProvider" in installed)
    )
    if use_cuda_family:
        _preload_nvidia_dlls(ort_module)
        options.enable_mem_pattern = True
        if use_trt:
            cache_dir = (
                Path(os.environ.get("LOCALAPPDATA") or tempfile.gettempdir())
                / "KnightLogics"
                / "PixelForgeAI"
                / "trt-cache"
            )
            cache_dir.mkdir(parents=True, exist_ok=True)
            providers.append(
                (
                    "TensorrtExecutionProvider",
                    {
                        "trt_fp16_enable": True,
                        "trt_engine_cache_enable": True,
                        "trt_engine_cache_path": str(cache_dir),
                    },
                )
            )
        if "CUDAExecutionProvider" in installed:
            providers.append("CUDAExecutionProvider")
        if "DmlExecutionProvider" in installed:
            providers.append("DmlExecutionProvider")
        providers.append("CPUExecutionProvider")
        return providers, options

    if "DmlExecutionProvider" in installed:
        options.enable_mem_pattern = False
        options.execution_mode = ort_module.ExecutionMode.ORT_SEQUENTIAL
        providers.append("DmlExecutionProvider")

    providers.append("CPUExecutionProvider")
    return providers, options


def select_optimal_tile_size(
    vram_mb: int,
    scale: int,
    provider: str,
    default_tile: int = 256,
) -> int:
    """Choose a VRAM-aware inference tile size to reduce dispatch & overlap overhead.

    Tier mapping:
      - ``>=12288 MB`` -> ``512`` for 4x / ``640`` for 2x
      - ``>=8192 MB``  -> ``384``
      - ``<6144 MB``   -> ``256`` (or ``default_tile`` when VRAM/GPU unknown)
    """
    mem = int(vram_mb or 0)
    prov = str(provider or "").lower()
    if mem <= 0 or "cpu" in prov:
        return max(128, int(default_tile))
    if mem >= 12288:
        return 640 if int(scale) <= 2 else 512
    if mem >= 8192:
        return 384
    if mem < 6144:
        return 256
    return max(256, int(default_tile))


class OnnxUpscaler:
    """Tiled SPAN inference with context around every output tile."""

    def __init__(
        self,
        model_path: Path,
        scale: int,
        tile_size: int = 256,
        context: int = 16,
        *,
        prefer_cuda: bool = True,
    ):
        try:
            import numpy as np
            import onnxruntime as ort
        except ImportError as exc:
            raise RuntimeError(
                "The DirectML engine is not installed. Reinstall PixelForge AI with its ONNX runtime."
            ) from exc

        if not model_path.is_file():
            raise FileNotFoundError(f"ONNX model not found: {model_path}")
        self.np = np
        self.ort = ort
        self.model_path = Path(model_path)
        self.scale = int(scale)
        self.tile_size = max(64, int(tile_size))
        self.context = max(8, int(context))

        providers, options = select_execution_providers(ort, prefer_cuda=prefer_cuda)
        self.session = ort.InferenceSession(str(self.model_path), sess_options=options, providers=providers)
        self.input_name = self.session.get_inputs()[0].name
        self.provider = self.session.get_providers()[0]

    @staticmethod
    def _round_up(value: int, multiple: int = 8) -> int:
        return ((int(value) + multiple - 1) // multiple) * multiple

    def _infer_tile(self, tile, *, peak_value: float = 255.0, output_dtype=None):
        np = self.np
        height, width = tile.shape[:2]
        padded_h = self._round_up(height)
        padded_w = self._round_up(width)
        if padded_h != height or padded_w != width:
            tile = np.pad(tile, ((0, padded_h - height), (0, padded_w - width), (0, 0)), mode="reflect")
        tensor = np.ascontiguousarray(tile.transpose(2, 0, 1)[None, ...], dtype=np.float32) / peak_value
        result = self.session.run(None, {self.input_name: tensor})[0][0]
        dtype = output_dtype or np.uint8
        result = np.clip(result.transpose(1, 2, 0) * peak_value, 0.0, peak_value).round().astype(dtype)
        return result[: height * self.scale, : width * self.scale]

    def upscale_array(
        self,
        pixels,
        *,
        cancel_event: Event | None = None,
        progress: Callable[[int, int], None] | None = None,
    ):
        """Upscale an RGB uint8/uint16 array without reducing its sample precision.

        The ONNX models consume FP32 tensors.  A uint16 source is therefore
        normalized from 0..65535 directly, rather than being quantized through
        Pillow's 8-bit RGB conversion first.
        """
        np = self.np
        source = np.asarray(pixels)
        if source.ndim != 3 or source.shape[2] != 3:
            raise ValueError("Expected an HxWx3 RGB array")
        if source.dtype == np.uint8:
            peak_value = 255.0
            output_dtype = np.uint8
        elif source.dtype == np.uint16:
            peak_value = 65535.0
            output_dtype = np.uint16
        else:
            raise TypeError("Only uint8 and uint16 RGB arrays are supported")

        height, width = source.shape[:2]
        output = np.empty((height * self.scale, width * self.scale, 3), dtype=output_dtype)

        tile_size = self.tile_size
        while True:
            x_starts = list(range(0, width, tile_size))
            y_starts = list(range(0, height, tile_size))
            total = len(x_starts) * len(y_starts)
            completed = 0
            try:
                for y0 in y_starts:
                    y1 = min(height, y0 + tile_size)
                    for x0 in x_starts:
                        if cancel_event and cancel_event.is_set():
                            raise RuntimeError("Preview canceled by user")
                        x1 = min(width, x0 + tile_size)
                        sx0 = max(0, x0 - self.context)
                        sy0 = max(0, y0 - self.context)
                        sx1 = min(width, x1 + self.context)
                        sy1 = min(height, y1 + self.context)
                        inferred = self._infer_tile(
                            source[sy0:sy1, sx0:sx1],
                            peak_value=peak_value,
                            output_dtype=output_dtype,
                        )

                        crop_x0 = (x0 - sx0) * self.scale
                        crop_y0 = (y0 - sy0) * self.scale
                        crop_x1 = crop_x0 + ((x1 - x0) * self.scale)
                        crop_y1 = crop_y0 + ((y1 - y0) * self.scale)
                        output[y0 * self.scale:y1 * self.scale, x0 * self.scale:x1 * self.scale] = inferred[
                            crop_y0:crop_y1, crop_x0:crop_x1
                        ]
                        completed += 1
                        if progress:
                            progress(completed, total)
                return output
            except Exception as exc:
                if _is_oom_error(exc) and tile_size > 128:
                    tile_size = max(128, tile_size // 2)
                    self.tile_size = tile_size
                    continue
                raise

    def upscale_image(
        self,
        source,
        *,
        cancel_event: Event | None = None,
        progress: Callable[[int, int], None] | None = None,
    ):
        """Upscale a PIL RGB image while bounding GPU memory with contextual tiles."""
        from PIL import Image

        rgb = source.convert("RGB")
        pixels = self.np.asarray(rgb, dtype=self.np.uint8)
        output = self.upscale_array(pixels, cancel_event=cancel_event, progress=progress)
        return Image.fromarray(output, mode="RGB")


class RestoreUpscaler:
    """Tiled inference for fidelity-fused restore graphs on planar Y'CbCr 4:4:4.

    The caller hands over the decoded source planes (uint8 or uint16, limited
    range) and receives fused planes at ``scale`` x as uint16 ready for an
    FFmpeg ``yuv444p16le`` rawvideo input.  Colour conversion for the network
    input is done here with explicit coefficients, so results no longer depend
    on how a particular FFmpeg build negotiates RGB<->YUV matrices.

    ``context`` defaults to 24 source pixels: with 16 the compact networks left
    seams of up to ~2.5 8-bit code values; 24 keeps every seam below 0.3.
    """

    def __init__(
        self,
        model_path: Path,
        scale: int,
        tile_size: int = 256,
        context: int = 24,
        *,
        prefer_cuda: bool = True,
        allow_tensorrt: bool = True,
    ):
        try:
            import numpy as np
            import onnxruntime as ort
        except ImportError as exc:
            raise RuntimeError(
                "The DirectML engine is not installed. Reinstall PixelForge AI with its ONNX runtime."
            ) from exc
        if not Path(model_path).is_file():
            raise FileNotFoundError(f"ONNX model not found: {model_path}")
        self.np = np
        self.scale = int(scale)
        self.tile_size = max(64, int(tile_size))
        self.context = max(8, int(context))
        providers, options = select_execution_providers(
            ort, prefer_cuda=prefer_cuda, allow_tensorrt=allow_tensorrt
        )
        self.session = ort.InferenceSession(str(model_path), sess_options=options, providers=providers)
        self.provider = self.session.get_providers()[0]

    def _infer(self, rgb, yuv, params):
        np = self.np
        height, width = rgb.shape[1:]
        padded_h = ((height + 7) // 8) * 8
        padded_w = ((width + 7) // 8) * 8
        if padded_h != height or padded_w != width:
            pad = ((0, 0), (0, padded_h - height), (0, padded_w - width))
            rgb = np.pad(rgb, pad, mode="reflect")
            yuv = np.pad(yuv, pad, mode="reflect")
        out = self.session.run(
            None,
            {
                "rgb": np.ascontiguousarray(rgb[None], dtype=np.float32),
                "yuv": np.ascontiguousarray(yuv[None], dtype=np.float32),
                "params": params,
            },
        )[0][0]
        return out[:, : height * self.scale, : width * self.scale]

    def process(
        self,
        planes,
        *,
        matrix: str,
        detail: float,
        chroma_mix: float,
        cancel_event: Event | None = None,
        progress: Callable[[int, int], None] | None = None,
    ):
        """Fuse one frame.  ``planes`` is [3, h, w] uint8/uint16 limited-range Y'CbCr."""
        from .fidelity import _MATRICES, yuv_to_rgb

        np = self.np
        source = np.asarray(planes)
        if source.ndim != 3 or source.shape[0] != 3:
            raise ValueError("Expected planar [3, h, w] Y'CbCr samples")
        norm = NORM_16BIT if source.dtype == np.uint16 else NORM_8BIT
        yuv = source.astype(np.float32) / norm
        rgb = yuv_to_rgb(source[0], source[1], source[2], matrix=matrix, peak=norm)
        rgb = np.clip(rgb, 0.0, 1.0).transpose(2, 0, 1)
        kr, kb = _MATRICES[matrix]
        params = np.array([[detail, chroma_mix, kr, kb]], dtype=np.float32)

        height, width = source.shape[1:]
        output = np.empty((3, height * self.scale, width * self.scale), dtype=np.uint16)

        tile_size = self.tile_size
        while True:
            x_starts = list(range(0, width, tile_size))
            y_starts = list(range(0, height, tile_size))
            total = len(x_starts) * len(y_starts)
            completed = 0
            try:
                for y0 in y_starts:
                    y1 = min(height, y0 + tile_size)
                    for x0 in x_starts:
                        if cancel_event and cancel_event.is_set():
                            raise RuntimeError("Canceled by user")
                        x1 = min(width, x0 + tile_size)
                        sx0, sy0 = max(0, x0 - self.context), max(0, y0 - self.context)
                        sx1, sy1 = min(width, x1 + self.context), min(height, y1 + self.context)
                        fused = self._infer(rgb[:, sy0:sy1, sx0:sx1], yuv[:, sy0:sy1, sx0:sx1], params)
                        cy0, cx0 = (y0 - sy0) * self.scale, (x0 - sx0) * self.scale
                        cy1, cx1 = cy0 + (y1 - y0) * self.scale, cx0 + (x1 - x0) * self.scale
                        tile = fused[:, cy0:cy1, cx0:cx1] * NORM_16BIT
                        output[:, y0 * self.scale:y1 * self.scale, x0 * self.scale:x1 * self.scale] = np.clip(
                            np.rint(tile), 0, 65535
                        ).astype(np.uint16)
                        completed += 1
                        if progress:
                            progress(completed, total)
                return output
            except Exception as exc:
                if _is_oom_error(exc) and tile_size > 128:
                    tile_size = max(128, tile_size // 2)
                    self.tile_size = tile_size
                    continue
                raise

    def upscale_rgb_array(self, pixels, *, detail: float, chroma_mix: float,
                          cancel_event: Event | None = None,
                          progress: Callable[[int, int], None] | None = None):
        """RGB uint8 image -> fused RGB uint8 image (stills, previews, PNG frame folders)."""
        from .fidelity import rgb_to_yuv, yuv_to_rgb

        np = self.np
        rgb = np.asarray(pixels, dtype=np.float32) / 255.0
        # Stills carry no matrix; BT.709 round-trips exactly in float either way.
        y, u, v = rgb_to_yuv(rgb, matrix="bt709", peak=NORM_16BIT)
        planes = np.clip(np.rint(np.stack((y, u, v))), 0, 65535).astype(np.uint16)
        fused = self.process(planes, matrix="bt709", detail=detail, chroma_mix=chroma_mix,
                             cancel_event=cancel_event, progress=progress).astype(np.float32)
        out = yuv_to_rgb(fused[0], fused[1], fused[2], matrix="bt709", peak=NORM_16BIT)
        return np.clip(np.rint(out * 255.0), 0, 255).astype(np.uint8)

    def upscale_image(self, source, *, detail: float = 1.0, chroma_mix: float = 0.5,
                      cancel_event: Event | None = None,
                      progress: Callable[[int, int], None] | None = None):
        from PIL import Image

        pixels = self.np.asarray(source.convert("RGB"), dtype=self.np.uint8)
        return Image.fromarray(
            self.upscale_rgb_array(pixels, detail=detail, chroma_mix=chroma_mix,
                                   cancel_event=cancel_event, progress=progress),
            mode="RGB",
        )


class FusionHead:
    """Head-only fidelity fusion for engines that already produced RGB (NVIDIA RTX VSR).

    Same maths as the restore graphs: source low frequencies + engine detail,
    returned as 16-bit limited-range Y'CbCr for a ``yuv444p16le`` encoder input.
    """

    def __init__(self, model_path: Path, *, prefer_cuda: bool = True, allow_tensorrt: bool = True):
        import numpy as np
        import onnxruntime as ort

        if not Path(model_path).is_file():
            raise FileNotFoundError(f"Fusion head not found: {model_path}")
        self.np = np
        providers, options = select_execution_providers(
            ort, prefer_cuda=prefer_cuda, allow_tensorrt=allow_tensorrt
        )
        self.session = ort.InferenceSession(str(model_path), sess_options=options, providers=providers)
        self.provider = self.session.get_providers()[0]

    def fuse(self, ai_rgb8, planes8, *, matrix: str, detail: float, chroma_mix: float):
        """``ai_rgb8``: HxWx3 uint8 engine output; ``planes8``: [3,h,w] uint8 source Y'CbCr."""
        from .fidelity import _MATRICES

        np = self.np
        kr, kb = _MATRICES[matrix]
        ai = np.ascontiguousarray(np.asarray(ai_rgb8, dtype=np.float32).transpose(2, 0, 1)[None] / 255.0)
        yuv = np.ascontiguousarray(np.asarray(planes8, dtype=np.float32)[None] / NORM_8BIT)
        params = np.array([[detail, chroma_mix, kr, kb]], dtype=np.float32)
        fused = self.session.run(None, {"rgb": ai, "yuv": yuv, "params": params})[0][0]
        return np.clip(np.rint(fused * NORM_16BIT), 0, 65535).astype(np.uint16)


def upscale_file(
    input_path: Path,
    output_path: Path,
    model_path: Path,
    scale: int,
    *,
    tile_size: int = 256,
    cancel_event: Event | None = None,
    progress: Callable[[int, int], None] | None = None,
) -> str:
    """Upscale one image and return the provider used."""
    from PIL import Image

    runner = OnnxUpscaler(model_path, scale, tile_size=tile_size)
    with Image.open(input_path) as source:
        enhanced = runner.upscale_image(source, cancel_event=cancel_event, progress=progress)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    enhanced.save(output_path, format="PNG", compress_level=1)
    return runner.provider
