# PixelForge AI

Local Windows video and image enhancement app using SPAN DirectML, Real-ESRGAN, Real-CUGAN, SRMD, RealSR, Waifu2x, RIFE, and an optional NVIDIA RTX VSR engine with content-aware profiles, target-driven output, professional media controls, secure credit billing, and auto-update support.

## Features

- Profile-based quality/speed controls
- Three cached source-frame crop previews with progress, cancellation, and a draggable separator
- Same resolution, 1080p, 1440p, 4K, and 8K delivery targets
- Keep-source or one-click Smooth 60 FPS output using RIFE v4.25
- Capability-gated NVIDIA RTX VSR Ultra profile with a verified optional engine download; AMD, Intel, and unsupported NVIDIA systems retain the standard three-profile UI
- Stage-based ETA with hardware-aware estimation
- Bounded-memory DirectML streaming with a single final encode; disk-backed checkpoint batches for directory-only NCNN/RIFE engines
- Foolproof quality guard: idet-verified interlace detection with motion-compensated field reconstruction (no combing or window-row moiré), HDR/10-bit precision-safe routing, and confirmation for enlargement beyond a credible 4x detail-recovery range
- H.264, HEVC 10-bit, AV1 10-bit, ProRes 422 HQ, image sequences, NVENC, multiple audio tracks, subtitles, chapters, and metadata preservation
- Server-authoritative free-trial and purchased credits
- Failure-safe render reservations: commit on valid output, return on cancel/failure
- Direct in-app auto-update from GitHub Releases
- Windows standalone EXE packaging

## Engines (v1.0.23 — Fidelity Restore)

| Content | Fast Preview | Balanced / Max Detail | Notes |
|---|---|---|---|
| People / camera | SPAN Photo | **Fidelity Restore general** / **natural (grain-preserving)** | Compression-aware Real-ESRGAN v3 network; tone and colour anchored to the source |
| Anime / game / CG | ModernSpanimation | **Fidelity Restore anime** | Real-ESRGAN anime-video v3 network with the same fidelity head |
| Old / noisy | SRMD | **Fidelity Restore strong** | Looser anchor so heavily compressed sources can be rebuilt |
| Compatible NVIDIA RTX SDR | — | **NVIDIA VSR Ultra + fidelity head** (optional pack) | RTX output is re-anchored to the source tone/colour in Y'CbCr |
| Frame interpolation | RIFE v4.25 (recommended) | | 4.22-lite for previews; 4.26 available as the newer optional model |

**How Fidelity Restore works.** Frames are decoded as Y'CbCr and never round-trip
through an FFmpeg RGB conversion. The network sees R'G'B' we convert with explicit
coefficients; a fused ONNX head then keeps the source's low frequencies (tone,
colour, super-whites/blacks, large shapes) via an exact Lanczos-3 anchor and adds
only the network's texture/edge detail at a tested strength. The result goes to the
encoder as 16-bit 4:4:4, so 8-bit and 10-bit/HDR sources share one precision-safe path.
RealSR, Real-CUGAN, SRMD, Waifu2x and Real-ESRGAN NCNN engines remain available under
Advanced Options; they are no longer defaults (see `QUALITY_BENCHMARK.md`).

## Recommended First Run

- A first-run picker asks **People / camera**, **Anime / game**, or **Old / noisy**.
- Default Balanced + People/camera uses **Fidelity Restore general** after the frame-aligned benchmark.
- Anime profiles use ModernSpanimation (preview) or Fidelity Restore anime; restore profiles use SRMD (preview) or Fidelity Restore strong.
- Choose the delivery target rather than an engine scale; PixelForge resolves the internal native model pass and final dimensions.
- Choose **Keep source** or **Smooth 60 FPS** independently of the enhancement profile. Sources already near 60 FPS are preserved without unnecessary interpolation.
- The compare view shows three actual source frame numbers and defaults to a fast detail crop. Still frames do not represent interpolated motion.
- Advanced options stay collapsed behind the Advanced Options link.

## Optional NVIDIA RTX Engine

On supported Windows systems, PixelForge shows a fourth **NVIDIA RTX** speed profile. If the pack is absent, the app offers automatic first-run setup after disclosing the download size, and the same **Setup RTX** button remains available later. Every download is SHA-256 verified and must pass a real inference probe before the profile is enabled.

The universal EXE stays compact for AMD, Intel, and non-RTX systems. Releases also provide a larger `PixelForge-AI-NVIDIA_<version>_windows_x64.zip` with the verified engine already packaged as a sidecar, so compatible RTX owners can extract and run without a second download.

Requirements: NVIDIA Tensor Core GPU (RTX/Turing or newer), Windows driver 570.65 or newer, and at least 4 GB VRAM (8 GB recommended). PixelForge runs a real VSR inference probe before enabling the installed pack and leaves the standard profiles unchanged if installation or verification fails.

The engine uses NVIDIA VFX Video Super Resolution 0.1.0.1. NVIDIA VFX is proprietary software supplied under NVIDIA's redistributable package terms; its license PDFs and third-party notices are included in the optional pack. The current VSR input path is 8-bit SDR, so HDR/10-bit sources remain on PixelForge's RGB48/FP32 DirectML route.

DirectML SPAN video processing preserves high-bit sources as RGB48 through FP32 ONNX inference and feeds RGB48 directly to the final 10-bit encoder. The directory-only NCNN/RIFE and Pillow still-preview paths remain 8-bit; HDR metadata is preserved, but the bundled SPAN models are not advertised as HDR-trained models.

PixelForge does not make an unmeasured universal "better than Topaz" claim. The v1.0.20 matched-source video run covers live action, animation, restoration, interlacing, and 30-to-60 FPS motion with full-reference VMAF/SSIM/PSNR. It refined the RTX animation mode to Ultra, confirmed Real-CUGAN as the quality-first animation path, and quantified the RTX path's large speed advantage on supported live-action sources. See `QUALITY_BENCHMARK.md`, `tools/benchmark_representative_video.py`, and `tools/compare_topaz.py` for the evidence and reproducible claim gate.

## Secrets and Billing Configuration

Customer builds use `POST https://knightlogics.com/api/pixelforge-license`. No Stripe, SMTP, database, or signing secret is shipped in the EXE. New accounts receive 8 trial credits. Packs: 12/$5.00, 30/$10.00, 72/$20.00.

Anonymous diagnostics include only an app-scoped hashed device ID, app version, selected profile/model, coarse source dimensions/duration, and outcome. File names, media, computer name, raw machine identifiers, and email are not sent as diagnostics. Set `V11B_DISABLE_ANONYMOUS_DIAGNOSTICS=1` to opt out.

Local embedded billing and legacy code testing require both `V11B_DEV_MODE=1` and `V11B_BILLING_API_BASE=embedded://local`. They are not customer fallbacks.

## Local Run

```powershell
python process_full_video_ultimate.py
```

## Build Standalone EXE

```powershell
./build_release.ps1 -Version 1.0.22
```

To reproducibly build the optional NVIDIA sidecar pack:

```powershell
./build_nvidia_pack.ps1 -AppVersion 1.0.22
```

After both artifacts exist, the all-in-one archive can be regenerated without
recompiling the worker by running `./build_nvidia_edition.ps1 -AppVersion 1.0.22`.

Build output is generated in `release/`:

- `PixelForge-AI.exe` (single-file app)
- `PixelForge-AI_<version>_windows_x64.zip`
- `PixelForge-AI-NVIDIA_<version>_windows_x64.zip` (all-in-one RTX edition, when the NVIDIA pack is built)

## Release Asset Naming

The auto-updater selects the latest `.exe` asset from GitHub Releases, preferring names with PixelForge or v11b and a matching version.
