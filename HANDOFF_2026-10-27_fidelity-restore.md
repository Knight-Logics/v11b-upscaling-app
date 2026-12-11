# Handoff — PixelForge quality fix (Claude, 2026-10-27)

For Cursor / Codex / Grok Bot working in this folder. Nothing was committed, pushed, released, or posted.

## Why
Grok Bot posted "PixelForge 48.6 vs Lanczos 40.6 (animation); Lanczos 64.5 vs our quality profile 64.0 (faces)".
Investigation found:
1. **Broken benchmark.** `tools/benchmark_representative_video.py` aligned frames with `setpts=PTS-STARTPTS`.
   The MKV references (ms timestamps) and MP4 outputs (1/24 s) disagree by a fraction of a frame, so FFmpeg
   framesync scored every 3rd output frame against the previous reference frame. Reproduced the old libvmaf
   numbers to ±0.005 with that pairing. All v1.0.20–v1.0.22 metrics are ~10 VMAF low and must not be quoted.
2. **Real-CUGAN Max Detail (anime) posterised Sintel/CG.** It was ~8 dB PSNR below Lanczos, yet ranked #1 under the broken metric.
3. **RealSR DF2K (people) sharpened H.264 block edges.** That is why it lost to Lanczos on faces.
4. **RGB round trip darkened output** by ~1–1.5 Y code values (out-of-gamut clipping plus model tone drift).

## What changed
- `pixelforge/fidelity.py` (new): explicit Y'CbCr<->R'G'B' maths (BT.601/709/2020), blur, NumPy reference fusion.
- `pixelforge/onnx_upscale.py`: `RestoreModel`, `RESTORE_CATALOG`, `RestoreUpscaler` (tiled, context 24, 16-bit 4:4:4 out),
  `FusionHead` (RTX), `nvidia_fusion_head_file()`; 4 shipping graphs registered.
- `onnx-models/restore/*.onnx` (new): Real-ESRGAN v3 networks fused with the fidelity head, plus RTX heads x2/x3/x4.
  Rebuild with `tools/build_restore_models.py` (`build_shipping()`); needs torch + spandrel (dev only).
- `process_full_video_ultimate.py`:
  - `_run_restore_streaming_video()` path: decode yuv444p/yuv444p16le → graph → yuv444p16le into the encoder.
  - RTX streaming path optionally runs the fidelity head (`PipelineSettings.nvidia_fidelity`).
  - Frame-folder/preview support for restore models; `restore_detail` per profile; new `MODEL_DETAILS` rows.
- `pixelforge/presets.py`: Balanced/Max Detail → restore graphs; `RESTORE_DETAIL` table; legacy engines Advanced-only.
- `pixelforge/quality.py`: restore graphs are precision-safe; HDR guard routes to them.
- `tools/benchmark_representative_video.py`: index-aligned metrics, VMAF-NEG, v1.0.22 before/after rows.
- `tools/screen_restore_models.py`, `tools/run_quality_gate.py`, `RUN_QUALITY_GATE.vbs` (hidden runner).
- `build_release.ps1`: refuses to build if `onnx-models/screen*` research folders exist or restore graphs are missing.
- Tests: `tests/test_fidelity_restore.py` (new); preset/HDR expectations updated.
- Line endings preserved per line (several files are mixed CRLF/LF), so diffs show only real changes.

## Rules for whoever touches this next
- Any public quality claim must come from `RUN_QUALITY_GATE.vbs` output and include VMAF **and** VMAF-NEG.
  A config that raises VMAF but drops NEG below Lanczos is sharpening, not restoration.
- Suggested Grok Bot rule: do not auto-post benchmark numbers unless `_benchmarks/quality-gate.done` is newer
  than the last code change and every row beats `baseline_lanczos` on both metrics.
- Not done / open: version bump + release build, Topaz head-to-head (needs a Topaz render of the same degraded
  clips placed in `_benchmarks/representative-v1020/topaz/`), temporal multi-frame model (largest remaining gap).

## 2026-10-29 addendum — interlaced combing
- Grok Bot posted the **stale v1.0.20 interlaced sheet** (VMAF 36.8 vs 34.4). Those numbers come from the broken,
  frame-misaligned harness and from the old engines. The quality gate has not been re-run since the fix.
- Root cause: BWDIF spatially rebuilds a whole field on pans, so window rows alias into moiré.
  New: `pixelforge/deinterlace.py` (idet-verified, motion-compensated field reconstruction with OpenCV DIS).
  It is wired into `_interlace_plan()`, `_build_pre_filter()`, the restore/RTX/RGB streaming paths,
  `_mc_deinterlace_directory()` for NCNN frame folders, and the compare preview.
- Interlaced city: 42.4 → 65.0 VMAF and 39.0 → 60.3 VMAF-NEG (CPU run of the real pipeline). Tests are in
  `tests/test_deinterlace_mc.py`.
- `requirements.txt` gains `opencv-python-headless`, and `tools/run_quality_gate.py` installs requirements first.
