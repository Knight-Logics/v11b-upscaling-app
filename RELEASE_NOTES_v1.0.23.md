# PixelForge AI v1.0.23 (local release build)

## Tiered GPU Pipeline & Throughput Overhaul

- **VRAM-aware inference tiling + OOM auto-recovery:** Automatically selects larger tiles on 8 GB+ (`384`) and 12 GB+ (`512` for 4x / `640` for 2x) GPUs, with automatic tile-halving OOM retry down to `128` while preserving `context=24` seam quality.
- **3-stage async streaming (`pixelforge/streaming.py`):** Overlaps FFmpeg decode (+ optional DIS motion-compensated deinterlacing), GPU inference, and FFmpeg encode stdin writes across bounded queues (`maxsize=3`) with `4 MB` pipe buffers.
- **NVDEC hardware-accelerated decode:** Uses `-hwaccel cuda` for supported codecs (`h264`, `hevc`, `av1`, `vp9`, `mpeg2video`) when available, with automatic CPU decode fallback.
- **CUDA ONNX Runtime in RTX Pack:** Optional NVIDIA RTX Pack now bundles `onnxruntime-gpu` (CUDA 13 + cuDNN 9) for Blackwell/RTX CUDA restore offloading (`--mode restore`) and in-worker RTX VSR + Fidelity Head fusion (`--fuse-head`).
- **Unified Knight Account OTP support:** `KnightAccountClient` adds `request_code` and `verify_code` actions alongside existing license/credit flows.

## Fidelity Restore engine (new default for Balanced and Max Detail)

- New DirectML engine that works in Y'CbCr from decode to encode. Frames no longer
  round-trip through an FFmpeg RGB conversion, so tone, colour and super-whites/blacks
  cannot drift. The v1.0.22 RGB path darkened output by about 1–1.5 code values.
- Each restore graph is a compression-aware Real-ESRGAN v3 network fused with a
  PixelForge fidelity head in one ONNX file. The source's low frequencies come from an
  exact Lanczos-3 anchor. The network contributes only texture and edge detail, at a
  per-profile strength.
- Profiles:
  - People/camera: *restore-general* (Balanced) and *restore-natural* (Max Detail).
  - Anime/game/CG: *restore-anime*.
  - Old/noisy: *restore-strong*.
  - Fast Preview is unchanged.
- The NVIDIA RTX VSR profile now runs the same fidelity head on the RTX output.
- 8-bit, 10-bit and HDR sources share the same 16-bit 4:4:4 encoder hand-off, and
  the HDR precision guard now routes to the restore graphs.
- RealSR DF2K, Real-CUGAN and SRMD are no longer defaults. Real-CUGAN posterised
  CG/game footage. RealSR treated H.264 blocking as detail. All three remain under
  Advanced Options.

## Interlaced sources

- New motion-compensated field reconstruction (`pixelforge/deinterlace.py`) replaces BWDIF.
  It keeps the first field untouched and rebuilds the other from the neighbouring
  same-parity fields aligned with optical flow, so combing and the diagonal
  window-row moiré are gone.
- Interlacing and field order are measured with FFmpeg `idet`, not trusted from
  flags. Untagged interlaced video is caught, and flagged-but-progressive video is
  left alone.
- Interlaced city benchmark: VMAF 42.4 (Lanczos + BWDIF) and 44.7 (v1.0.22) → **65.0**,
  VMAF-NEG 39.0 → **60.3**. This applies to every path: restore, RTX, NCNN frame
  folders and previews.
- New dependency: `opencv-python-headless`. Without it, PixelForge falls back to BWDIF.

## Benchmark correction

- `tools/benchmark_representative_video.py` paired frames by container timestamp.
  The MKV references use millisecond timestamps and the MP4 outputs use exact 1/24 s
  steps, so every third output frame was scored against the previous reference frame.
  Every v1.0.20–v1.0.22 VMAF/SSIM/PSNR figure is affected (about 10 VMAF points low)
  and should not be quoted. This includes the "PixelForge 48.6 vs Lanczos 40.6"
  figures that were posted.
- The harness now pairs frames by index, reports VMAF **and VMAF-NEG** (no credit for
  sharpening or contrast tricks), and keeps v1.0.22 engine rows for before/after.
- `tools/screen_restore_models.py` (GPU model/strength screen) and
  `tools/run_quality_gate.py` with `RUN_QUALITY_GATE.vbs` (hidden one-click
  benchmark + unit tests) were added.

Results and attribution: `QUALITY_BENCHMARK.md`, `onnx-models/MODEL_NOTICES.md`.
