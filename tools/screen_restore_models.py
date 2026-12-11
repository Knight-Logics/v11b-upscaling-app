"""GPU screening of fidelity-restore graphs on the representative corpus.

Runs every ``onnx-models/screen/*.onnx`` (or the shipped restore catalog) over
each benchmark case at several detail strengths, encodes exactly like the app
(yuv444p16le -> libx264 CRF 15 yuv420p) and scores with libvmaf (VMAF and
VMAF-NEG), SSIM and PSNR using frame-index alignment.  Results go to
``<corpus>/report/screen-results.json`` and a Markdown table next to it.

Usage (from the project folder, any shell):
    .venv\\Scripts\\python.exe tools\\screen_restore_models.py
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import numpy as np  # noqa: E402

from pixelforge.fidelity import matrix_for  # noqa: E402
from pixelforge.media import probe_media  # noqa: E402

NO_WINDOW = getattr(subprocess, "CREATE_NO_WINDOW", 0)
CASES = {
    "live_faces_2x": ("live_faces_2x.mp4", "live_faces.mkv"),
    "live_restore_4x": ("live_restore_4x.mp4", "live_detail.mkv"),
    "animation_faces_2x": ("animation_faces_2x.mp4", "animation_faces.mkv"),
    "animation_arch_2x": ("animation_arch_2x.mp4", "animation_arch.mkv"),
}


def run(command: list[str], **kwargs) -> subprocess.CompletedProcess:
    return subprocess.run(command, check=True, creationflags=NO_WINDOW, **kwargs)


def rate(path: Path) -> tuple[int, int]:
    text = run(["ffprobe", "-v", "error", "-select_streams", "v:0", "-show_entries", "stream=r_frame_rate",
                "-of", "default=nw=1:nk=1", str(path)], capture_output=True, text=True).stdout.strip() or "24/1"
    num, _, den = text.partition("/")
    return int(num), int(den or 1)


def scores(candidate: Path, reference: Path, log_dir: Path) -> dict[str, float]:
    num, den = rate(reference)
    retime = f"settb=1/{num},setpts=N*{den}"
    pre = f"[0:v]{retime},format=yuv420p[d];[1:v]{retime},format=yuv420p[r];"
    out: dict[str, float] = {}
    for key, model in (("vmaf", ""), ("vmaf_neg", ":model=version=vmaf_v0.6.1neg")):
        log = log_dir / f"screen-{key}-{candidate.stem}.json"
        path = log.as_posix().replace(":", "\\:")
        run(["ffmpeg", "-hide_banner", "-loglevel", "error", "-i", str(candidate), "-i", str(reference), "-lavfi",
             pre + f"[d][r]libvmaf=log_fmt=json:log_path='{path}':n_threads=8{model}", "-f", "null", "-"])
        pooled = json.loads(log.read_text(encoding="utf-8"))["pooled_metrics"]
        out[key] = round(float(pooled["vmaf"]["mean"]), 3)
    for key, pattern in (("ssim", r"All:([0-9.]+)"), ("psnr", r"average:([0-9.]+)")):
        text = run(["ffmpeg", "-hide_banner", "-i", str(candidate), "-i", str(reference), "-lavfi",
                    pre + f"[d][r]{key}", "-f", "null", "-"], capture_output=True, text=True,
                   encoding="utf-8", errors="replace").stderr
        match = re.search(pattern, text)
        out[key] = round(float(match.group(1)), 4) if match else float("nan")
    return out


class Network:
    """Tiled network-only ONNX (rgb -> ai rgb), optional fixed input size."""

    def __init__(self, path: Path, scale: int, fixed: int = 0, tile: int = 384, context: int = 24):
        import onnxruntime as ort

        options = ort.SessionOptions()
        options.enable_mem_pattern = False
        options.execution_mode = ort.ExecutionMode.ORT_SEQUENTIAL
        providers = ["DmlExecutionProvider", "CPUExecutionProvider"]
        providers = [p for p in providers if p in ort.get_available_providers()]
        self.session = ort.InferenceSession(str(path), sess_options=options, providers=providers)
        self.provider = self.session.get_providers()[0]
        self.scale, self.fixed, self.context = scale, fixed, context
        self.tile = (fixed - 2 * context) if fixed else tile

    def __call__(self, rgb: np.ndarray) -> np.ndarray:
        _, h, w = rgb.shape
        s, c = self.scale, self.context
        out = np.empty((3, h * s, w * s), np.float32)
        for y0 in range(0, h, self.tile):
            for x0 in range(0, w, self.tile):
                y1, x1 = min(h, y0 + self.tile), min(w, x0 + self.tile)
                sy0, sx0 = max(0, y0 - c), max(0, x0 - c)
                sy1, sx1 = min(h, y1 + c), min(w, x1 + c)
                tile = rgb[:, sy0:sy1, sx0:sx1]
                th, tw = tile.shape[1:]
                if self.fixed:
                    ph, pw = self.fixed - th, self.fixed - tw
                else:
                    ph, pw = (-th) % 8, (-tw) % 8
                if ph or pw:
                    tile = np.pad(tile, ((0, 0), (0, ph), (0, pw)), mode="reflect")
                ai = self.session.run(None, {"rgb": np.ascontiguousarray(tile[None], np.float32)})[0][0]
                cy0, cx0 = (y0 - sy0) * s, (x0 - sx0) * s
                out[:, y0 * s:y1 * s, x0 * s:x1 * s] = ai[:, cy0:cy0 + (y1 - y0) * s, cx0:cx0 + (x1 - x0) * s]
        return out


class Head:
    def __init__(self, path: Path):
        import onnxruntime as ort

        providers = [p for p in ["DmlExecutionProvider", "CPUExecutionProvider"] if p in ort.get_available_providers()]
        self.session = ort.InferenceSession(str(path), providers=providers)

    def __call__(self, ai: np.ndarray, yuv: np.ndarray, params: np.ndarray) -> np.ndarray:
        return self.session.run(None, {"rgb": ai[None], "yuv": yuv[None], "params": params})[0][0]


def render_combos(entry: dict, models_dir: Path, source: Path, reference: Path, outputs: dict, heads: dict,
                  chroma_mix: float) -> float:
    """One network pass per frame, every (sigma, detail) combo encoded in parallel."""
    from pixelforge.fidelity import _MATRICES, yuv_to_rgb

    media = probe_media(source)
    ref = probe_media(reference)
    matrix = matrix_for(media.color_space)
    kr, kb = _MATRICES[matrix]
    net = Network(models_dir / entry["file"], int(entry["scale"]), fixed=int(entry.get("fixed", 0)))
    w, h, s = media.width, media.height, int(entry["scale"])
    num, den = rate(source)
    decode = subprocess.Popen(["ffmpeg", "-v", "error", "-i", str(source), "-vf", "scale=out_range=tv,format=yuv444p",
                               "-f", "rawvideo", "-pix_fmt", "yuv444p", "-"], stdout=subprocess.PIPE,
                              creationflags=NO_WINDOW)
    encoders = {}
    for combo, output in outputs.items():
        encoders[combo] = subprocess.Popen(
            ["ffmpeg", "-y", "-v", "error", "-f", "rawvideo", "-pixel_format", "yuv444p16le", "-color_range", "tv",
             "-video_size", f"{w * s}x{h * s}", "-framerate", f"{num}/{den}", "-i", "-",
             "-vf", f"scale={ref.width}:{ref.height}:flags=lanczos", "-c:v", "libx264", "-crf", "15",
             "-preset", "veryfast", "-pix_fmt", "yuv420p", "-color_range", "tv", str(output)],
            stdin=subprocess.PIPE, creationflags=NO_WINDOW)
    started = time.perf_counter()
    frame_bytes = w * h * 3
    while True:
        raw = decode.stdout.read(frame_bytes)
        if len(raw) < frame_bytes:
            break
        planes = np.frombuffer(raw, np.uint8).reshape(3, h, w)
        rgb = np.clip(yuv_to_rgb(planes[0], planes[1], planes[2], matrix=matrix, peak=255.0), 0, 1).transpose(2, 0, 1)
        ai = net(np.ascontiguousarray(rgb, np.float32))
        yuv = planes.astype(np.float32) / 255.0
        for (sigma, detail), proc in encoders.items():
            params = np.array([[detail, chroma_mix, kr, kb]], np.float32)
            fused = heads[sigma](ai, yuv, params) * (255.0 * 256.0)
            proc.stdin.write(np.clip(np.rint(fused), 0, 65535).astype("<u2").tobytes())
    for proc in encoders.values():
        proc.stdin.close()
        proc.wait()
    decode.wait()
    return time.perf_counter() - started


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--corpus", type=Path, default=ROOT / "_benchmarks" / "representative-v1020")
    parser.add_argument("--models", type=Path, default=ROOT / "onnx-models" / "screen")
    parser.add_argument("--tag", default="", help="suffix for result files (keeps earlier screens)")
    parser.add_argument("--details", default="1.0,1.25")
    parser.add_argument("--sigmas", default="")
    parser.add_argument("--chroma-mix", type=float, default=0.5)
    args = parser.parse_args()
    out_dir = args.corpus / "screen"
    report_dir = args.corpus / "report"
    out_dir.mkdir(parents=True, exist_ok=True)
    report_dir.mkdir(parents=True, exist_ok=True)
    details = [float(x) for x in args.details.split(",")]
    manifest = json.loads((args.models / "manifest.json").read_text(encoding="utf-8"))
    # head_x{scale}_s{sigma}.onnx = Lanczos-based heads per model scale (preferred);
    # head_s{sigma}.onnx = legacy bilinear heads usable at any scale.
    heads: dict[int, dict[float, Head]] = {}
    for head_file in sorted(args.models.glob("head_*.onnx")):
        match = re.fullmatch(r"head_(?:x(\d+)_)?s([0-9.]+)", head_file.stem)
        if match:
            heads.setdefault(int(match.group(1) or 0), {})[float(match.group(2))] = Head(head_file)
    results: list[dict] = []
    import onnxruntime as ort

    print(json.dumps({"providers": ort.get_available_providers(), "onnxruntime": ort.__version__}), flush=True)
    for case, (src_name, ref_name) in CASES.items():
        source = args.corpus / "degraded" / src_name
        reference = args.corpus / "reference" / ref_name
        baseline = out_dir / f"{case}__lanczos.mp4"
        ref = probe_media(reference)
        run(["ffmpeg", "-y", "-v", "error", "-i", str(source), "-vf", f"scale={ref.width}:{ref.height}:flags=lanczos",
             "-c:v", "libx264", "-crf", "15", "-preset", "veryfast", "-pix_fmt", "yuv420p", str(baseline)])
        results.append({"case": case, "candidate": "lanczos", "seconds": 0.0, **scores(baseline, reference, report_dir)})
        print(json.dumps(results[-1]), flush=True)
        for entry in manifest:
            if case not in entry.get("cases", list(CASES)):
                continue
            scale_heads = heads.get(int(entry["scale"])) or heads.get(0, {})
            sigmas = [float(x) for x in args.sigmas.split(",")] if args.sigmas else sorted(scale_heads)
            outputs = {(sigma, detail): out_dir / f"{case}__{entry['key']}_s{sigma:g}_d{detail:g}.mp4"
                       for sigma in sigmas for detail in details}
            seconds = render_combos(entry, args.models, source, reference, outputs, scale_heads, args.chroma_mix)
            for (sigma, detail), output in outputs.items():
                results.append({"case": case, "candidate": f"{entry['key']} s{sigma:g} d{detail:g}",
                                "seconds": round(seconds, 2), **scores(output, reference, report_dir)})
                print(json.dumps(results[-1]), flush=True)
            (report_dir / f"screen-results{args.tag}.json").write_text(json.dumps(results, indent=2), encoding="utf-8")
        (report_dir / f"screen-results{args.tag}.json").write_text(json.dumps(results, indent=2), encoding="utf-8")
    lines = ["| case | candidate | VMAF | VMAF-NEG | SSIM | PSNR | s |", "|---|---|---:|---:|---:|---:|---:|"]
    for row in results:
        lines.append(f"| {row['case']} | {row['candidate']} | {row['vmaf']} | {row['vmaf_neg']} | {row['ssim']} | "
                     f"{row['psnr']} | {row['seconds']} |")
    (report_dir / f"screen-results{args.tag}.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    (report_dir / f"screen{args.tag}.done").write_text(time.strftime("%Y-%m-%d %H:%M:%S"), encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
