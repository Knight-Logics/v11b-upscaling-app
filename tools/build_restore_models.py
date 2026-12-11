"""Build PixelForge "Restore" ONNX models: SR network + fidelity head in one graph.

Developer-only tool (needs torch + spandrel).  The shipped app only needs
onnxruntime-directml.  Each exported graph takes:

* ``rgb``  [1,3,h,w] float32, source frame as R'G'B' clipped to 0..1 (model input)
* ``yuv``  [1,3,h,w] float32, the *same* source frame as limited-range Y'CbCr
  code values divided by the peak (unclipped; carries super-whites/blacks)
* ``params`` [1,4] float32: luma detail, chroma mix, rgb->yuv matrix Kr, Kb

and returns ``out`` [1,3,s*h,s*w]: fused Y'CbCr (same normalisation as ``yuv``).

The fusion keeps the source's low frequencies (tone, colour, large shapes) and
takes texture/edges from the network.  See ``pixelforge/fidelity.py`` for the
reference NumPy implementation used by the tests.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
from pathlib import Path

import torch
import torch.nn.functional as F


def gaussian_taps(sigma: float) -> torch.Tensor:
    radius = max(1, int(math.ceil(3.0 * sigma)))
    x = torch.arange(-radius, radius + 1, dtype=torch.float32)
    taps = torch.exp(-0.5 * (x / sigma) ** 2)
    return taps / taps.sum()


def lanczos_phase_taps(scale: int, lobes: int = 3) -> tuple[torch.Tensor, int]:
    """Per-output-phase Lanczos weights for integer upscaling with half-pixel centres.

    Output pixel ``s*i + p`` sits at source coordinate ``i + (p + 0.5)/s - 0.5``;
    tap ``t`` (relative to ``i``) is weighted by ``L(offset_p - t)``.  Returns a
    [scale, taps] tensor (rows normalised) and the left padding in source pixels.
    """
    import math as _m

    def lanczos(x: float) -> float:
        if x == 0.0:
            return 1.0
        if abs(x) >= lobes:
            return 0.0
        px = _m.pi * x
        return lobes * _m.sin(px) * _m.sin(px / lobes) / (px * px)

    left, right = lobes, lobes
    rows = []
    for phase in range(scale):
        offset = (phase + 0.5) / scale - 0.5
        row = [lanczos(offset - t) for t in range(-left, right + 1)]
        total = sum(row)
        rows.append([w / total for w in row])
    return torch.tensor(rows, dtype=torch.float32), left


class LanczosUpsample(torch.nn.Module):
    """Exact integer-factor Lanczos-3 upsampling as conv + DepthToSpace (DirectML-native ops)."""

    def __init__(self, scale: int):
        super().__init__()
        self.scale = int(scale)
        taps, self.pad = lanczos_phase_taps(self.scale)
        k = taps.shape[1]
        # 2-D separable kernel per (phase_y, phase_x) -> scale*scale output channels per input channel.
        kernel = torch.einsum("yi,xj->yxij", taps, taps).reshape(self.scale * self.scale, 1, k, k)
        self.register_buffer("kernel", kernel.repeat(3, 1, 1, 1))  # groups=3 -> [3*s*s, 1, k, k]

    def forward(self, x: torch.Tensor) -> torch.Tensor:
        if self.scale == 1:
            return x
        p = self.pad
        x = F.pad(x, (p, p, p, p), mode="replicate")
        y = F.conv2d(x, self.kernel, groups=3)
        return F.pixel_shuffle(y, self.scale)


class FidelityHead(torch.nn.Module):
    def __init__(self, scale: int, sigma: float, match_size: bool = False):
        super().__init__()
        self.scale = int(scale)
        self.match_size = bool(match_size)
        taps = gaussian_taps(sigma)
        self.radius = (taps.numel() - 1) // 2
        self.register_buffer("kx", taps.view(1, 1, 1, -1).repeat(3, 1, 1, 1))
        self.register_buffer("ky", taps.view(1, 1, -1, 1).repeat(3, 1, 1, 1))
        self.upsample = LanczosUpsample(self.scale) if self.scale > 1 else None

    def blur(self, x: torch.Tensor) -> torch.Tensor:
        r = self.radius
        x = F.pad(x, (r, r, 0, 0), mode="replicate")
        x = F.conv2d(x, self.kx, groups=3)
        x = F.pad(x, (0, 0, r, r), mode="replicate")
        return F.conv2d(x, self.ky, groups=3)

    def forward(self, ai_rgb: torch.Tensor, src_yuv: torch.Tensor, params: torch.Tensor) -> torch.Tensor:
        detail_y = params[:, 0:1].view(1, 1, 1, 1)
        mix = params[:, 1:2].view(1, 1, 1, 1)
        kr = params[:, 2:3].view(1, 1, 1, 1)
        kb = params[:, 3:4].view(1, 1, 1, 1)
        kg = 1.0 - kr - kb
        r, g, b = ai_rgb[:, 0:1], ai_rgb[:, 1:2], ai_rgb[:, 2:3]
        yn = kr * r + kg * g + kb * b
        cb = (b - yn) / (2.0 * (1.0 - kb))
        cr = (r - yn) / (2.0 * (1.0 - kr))
        ai_yuv = torch.cat(
            (16.0 / 255.0 + (219.0 / 255.0) * yn, 128.0 / 255.0 + (224.0 / 255.0) * cb, 128.0 / 255.0 + (224.0 / 255.0) * cr),
            dim=1,
        )
        if self.upsample is not None:
            # Integer-scale graphs: exact Lanczos-3 (bilinear measurably softened the anchor).
            base = self.upsample(src_yuv)
            if self.match_size:
                # Engines that emit the delivery size directly (NVIDIA RTX VSR):
                # Lanczos to the nearest integer factor, then a near-identity
                # bilinear step to the exact output size.
                base = F.interpolate(base, size=ai_rgb.shape[-2:], mode="bilinear", align_corners=False)
        else:
            # Head-only (arbitrary engine output size): caller supplies a pre-scaled
            # source when it can; otherwise bilinear is the DirectML-native fallback.
            base = F.interpolate(src_yuv, size=ai_rgb.shape[-2:], mode="bilinear", align_corners=False)
        anchor = self.blur(base)
        detail = ai_yuv - self.blur(ai_yuv)
        weights = torch.cat((detail_y, mix, mix), dim=1)
        keep = torch.cat((torch.zeros_like(mix), 1.0 - mix, 1.0 - mix), dim=1)
        return anchor + weights * detail + keep * (base - anchor)


class RestoreGraph(torch.nn.Module):
    def __init__(self, network: torch.nn.Module, scale: int, sigma: float):
        super().__init__()
        self.network = network
        self.head = FidelityHead(scale, sigma)

    def forward(self, rgb: torch.Tensor, yuv: torch.Tensor, params: torch.Tensor) -> torch.Tensor:
        ai = self.network(rgb).clamp(0.0, 1.0)
        return self.head(ai, yuv, params)


class HeadOnly(torch.nn.Module):
    """Fusion head for engines that already produced RGB (NCNN, NVIDIA VSR)."""

    def __init__(self, sigma: float, scale: int = 1, match_size: bool = False):
        super().__init__()
        self.head = FidelityHead(scale, sigma, match_size=match_size)

    def forward(self, ai_rgb: torch.Tensor, yuv: torch.Tensor, params: torch.Tensor) -> torch.Tensor:
        return self.head(ai_rgb, yuv, params)


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def export(module: torch.nn.Module, scale: int, destination: Path, *, fp16_weights: bool = False, head_only: bool = False) -> None:
    module.eval()
    h, w = 64, 64
    rgb = torch.rand(1, 3, h * (scale if head_only else 1), w * (scale if head_only else 1))
    yuv = torch.rand(1, 3, h, w)
    params = torch.tensor([[1.0, 0.5, 0.299, 0.114]])
    destination.parent.mkdir(parents=True, exist_ok=True)
    torch.onnx.export(
        module,
        (rgb, yuv, params),
        str(destination),
        input_names=["rgb", "yuv", "params"],
        output_names=["out"],
        dynamic_axes={"rgb": {2: "h", 3: "w"}, "yuv": {2: "lh", 3: "lw"}, "out": {2: "oh", 3: "ow"}},
        opset_version=17,
        do_constant_folding=True,
        dynamo=False,
    )
    if fp16_weights:
        import onnx
        from onnx import numpy_helper
        import numpy as np

        model = onnx.load(str(destination))
        # Store large conv weights as fp16 + Cast to keep the file small while
        # computing in fp32 (DirectML-safe, no fp16 precision loss in activations).
        new_inits = []
        nodes = []
        for init in model.graph.initializer:
            arr = numpy_helper.to_array(init)
            if arr.dtype == np.float32 and arr.size >= 4096:
                half = numpy_helper.from_array(arr.astype(np.float16), init.name + "_fp16")
                new_inits.append(half)
                nodes.append(onnx.helper.make_node("Cast", [half.name], [init.name], to=onnx.TensorProto.FLOAT))
            else:
                new_inits.append(init)
        del model.graph.initializer[:]
        model.graph.initializer.extend(new_inits)
        for node in reversed(nodes):
            model.graph.node.insert(0, node)
        onnx.save(model, str(destination))


def main() -> int:
    import spandrel

    parser = argparse.ArgumentParser()
    parser.add_argument("--weights", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--sigma", type=float, default=2.0)
    parser.add_argument("--fp16-weights", action="store_true")
    args = parser.parse_args()
    descriptor = spandrel.ModelLoader().load_from_file(str(args.weights))
    network = descriptor.model.eval()
    graph = RestoreGraph(network, descriptor.scale, args.sigma)
    export(graph, descriptor.scale, args.output, fp16_weights=args.fp16_weights)
    print(json.dumps({"output": str(args.output), "scale": descriptor.scale, "sigma": args.sigma,
                      "bytes": args.output.stat().st_size, "sha256": sha256(args.output)}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())


def export_network_only(weights: Path, destination: Path, *, fp16_weights: bool = False) -> dict:
    """Plain network (rgb -> rgb) for GPU screening; fused with a head at ship time."""
    import spandrel

    descriptor = spandrel.ModelLoader().load_from_file(str(weights))
    network = descriptor.model.eval()

    class Plain(torch.nn.Module):
        def __init__(self, net):
            super().__init__()
            self.net = net

        def forward(self, rgb):
            return self.net(rgb).clamp(0.0, 1.0)

    destination.parent.mkdir(parents=True, exist_ok=True)
    torch.onnx.export(
        Plain(network).eval(), (torch.rand(1, 3, 64, 64),), str(destination),
        input_names=["rgb"], output_names=["ai"],
        dynamic_axes={"rgb": {2: "h", 3: "w"}, "ai": {2: "oh", 3: "ow"}},
        opset_version=17, do_constant_folding=True, dynamo=False,
    )
    if fp16_weights:
        _store_fp16_weights(destination)
    return {"scale": descriptor.scale, "arch": descriptor.architecture.name, "bytes": destination.stat().st_size}


def export_head(sigma: float, destination: Path, scale: int = 1, match_size: bool = False) -> None:
    export(HeadOnly(sigma, scale, match_size), max(1, scale), destination, head_only=True)


def _store_fp16_weights(destination: Path) -> None:
    import numpy as np
    import onnx
    from onnx import numpy_helper

    model = onnx.load(str(destination))
    new_inits, casts = [], []
    for init in model.graph.initializer:
        arr = numpy_helper.to_array(init)
        if arr.dtype == np.float32 and arr.size >= 4096:
            half = numpy_helper.from_array(arr.astype(np.float16), init.name + "_fp16")
            new_inits.append(half)
            casts.append(onnx.helper.make_node("Cast", [half.name], [init.name], to=onnx.TensorProto.FLOAT))
        else:
            new_inits.append(init)
    del model.graph.initializer[:]
    model.graph.initializer.extend(new_inits)
    for node in reversed(casts):
        model.graph.node.insert(0, node)
    onnx.save(model, str(destination))


def save_split_external(source: Path, destination: Path, max_part_bytes: int = 28 * 1024 * 1024) -> list[Path]:
    """Re-save a large ONNX model with its weights spread over <= max_part_bytes .bin parts.

    Keeps every file under the 30 MB transfer limit used for the device sync
    while remaining a standard ONNX external-data model that ORT loads as-is.
    """
    import onnx
    from onnx.external_data_helper import set_external_data

    model = onnx.load(str(source))
    parts: list[Path] = []
    part_index, offset = 0, 0
    blobs: dict[int, bytearray] = {0: bytearray()}
    for tensor in model.graph.initializer:
        raw = tensor.raw_data if tensor.HasField("raw_data") else onnx.numpy_helper.from_array(
            onnx.numpy_helper.to_array(tensor)).raw_data
        if len(raw) < 1024:
            continue
        if offset and offset + len(raw) > max_part_bytes:
            part_index += 1
            offset = 0
            blobs[part_index] = bytearray()
        location = f"{destination.stem}.part{part_index}.bin"
        blobs[part_index] += raw
        set_external_data(tensor, location=location, offset=offset, length=len(raw))
        tensor.ClearField("raw_data")
        tensor.data_location = onnx.TensorProto.EXTERNAL
        offset += len(raw)
    destination.parent.mkdir(parents=True, exist_ok=True)
    for index, blob in blobs.items():
        part = destination.parent / f"{destination.stem}.part{index}.bin"
        part.write_bytes(bytes(blob))
        parts.append(part)
    with destination.open("wb") as handle:
        handle.write(model.SerializeToString())
    return parts


# Shipping set: (catalog key, weights file, sigma in model-output pixels).
# Sigma/detail values come from the matched-source GPU screen recorded in
# QUALITY_BENCHMARK.md; change them only together with a new screen.
SHIPPING_GRAPHS = {
    # People/camera, Balanced: compression-aware general model, tight anchor.
    "restore-general-x4": ("realesr-general-x4v3.pth", 2.0),
    # People/camera, Max Detail: weak-denoise variant keeps natural grain/texture.
    "restore-natural-x4": ("realesr-general-wdn-x4v3.pth", 3.0),
    # Old/noisy: same network, looser anchor so the model can rebuild more.
    "restore-strong-x4": ("realesr-general-x4v3.pth", 4.0),
    # Anime/game/CG: Real-ESRGAN anime-video network.
    "restore-anime-x4": ("realesr-animevideov3.pth", 4.0),
}


def build_shipping(weights_dir: Path, out_dir: Path) -> list[dict]:
    """Export every shipping restore graph (+ the RTX head) and return manifest rows."""
    import spandrel

    rows = []
    out_dir.mkdir(parents=True, exist_ok=True)
    for key, (weights, sigma) in SHIPPING_GRAPHS.items():
        descriptor = spandrel.ModelLoader().load_from_file(str(weights_dir / weights))
        destination = out_dir / f"{key}.onnx"
        export(RestoreGraph(descriptor.model.eval(), descriptor.scale, sigma), descriptor.scale, destination)
        rows.append({"key": key, "file": f"restore/{destination.name}", "scale": descriptor.scale, "sigma": sigma,
                     "bytes": destination.stat().st_size, "sha256": sha256(destination)})
    for factor in (2, 3, 4):
        head = out_dir / f"fidelity_head_nvidia_x{factor}.onnx"
        export_head(NVIDIA_HEAD_SIGMA, head, scale=factor, match_size=True)
        rows.append({"key": f"nvidia-head-x{factor}", "file": f"restore/{head.name}", "scale": factor,
                     "sigma": NVIDIA_HEAD_SIGMA, "bytes": head.stat().st_size, "sha256": sha256(head)})
    return rows


NVIDIA_HEAD_SIGMA = 2.0
