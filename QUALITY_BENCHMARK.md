# PixelForge quality benchmark

PixelForge does not claim to beat Topaz Video globally. Every preset is gated by repeatable, category-specific tests that use the exact same degraded input for every candidate. A preset must beat a plain Lanczos resize on **both** VMAF and VMAF-NEG. VMAF-NEG gives no credit for sharpening or contrast tricks.

## v1.0.23 correction: the v1.0.20–v1.0.22 numbers are invalid

`tools/benchmark_representative_video.py` aligned candidate and reference with `setpts=PTS-STARTPTS`. The lossless references are Matroska files with millisecond timestamps (0, 42, 83, 125 ms …). The outputs are MP4s with exact 1/24 s steps (0, 41.67, 83.33 ms …). FFmpeg's metric framesync therefore scored every third output frame against the *previous* reference frame. Pairing frames that way reproduces the recorded libvmaf scores to within ±0.005 (for example, Lanczos on live faces: 64.4913 recorded, 64.488 reproduced). Scored correctly, every candidate gains about 10 VMAF points. The broken pairing also hid real defects:

- **Real-CUGAN Max Detail posterised CG/game footage.** It scored about 8 dB PSNR below Lanczos on *Sintel*, yet the broken metric ranked it first.
- **RealSR DF2K treated H.264 block edges as detail.** It lost to Lanczos on the faces clip.
- **The RGB round trip clipped super-whites and shifted tone.** Output came out about 1–1.5 luma code values darker.

The harness now retimes both inputs with `settb=1/<fps>,setpts=N*<den>` (frame index, not timestamp). It also reports VMAF-NEG and keeps the v1.0.22 engines as before/after rows.

## v1.0.23 Fidelity Restore engine

Balanced and Max Detail now run a fused ONNX graph on DirectML:

1. A compression-aware Real-ESRGAN v3 network (`realesr-general-x4v3`, `-wdn-x4v3` or `realesr-animevideov3`).
2. A PixelForge fidelity head. It keeps the source's low frequencies through an exact Lanczos-3 anchor and adds the network's detail above a per-graph Gaussian cut-off (sigma), scaled by a per-profile detail strength.

Decode and encode stay in Y'CbCr (16-bit 4:4:4 into the encoder), so no RGB clipping or matrix guessing is left in the path. The NVIDIA RTX profile applies the same head to the RTX output.

### Model screen (RTX 5070 Ti, DirectML, 48 frames, CRF 15)

`tools/screen_restore_models.py` scored 8 networks × 3 sigmas × 2 strengths on four clips. This first screen used a bilinear anchor; the shipped graphs use Lanczos, which scores higher. Compact Real-ESRGAN v3 networks beat SwinIR-M, RRDB x4plus, BSRGAN and anime-6B on VMAF-NEG while running 2–4× faster. Representative rows:

| Clip | Candidate | VMAF | VMAF-NEG | SSIM |
|---|---|---:|---:|---:|
| Animation architecture 2x (the posted scene) | Lanczos | 64.78 | 62.34 | 0.8338 |
| | animevideov3, sigma 4, detail 1.25 | **75.87** | **70.02** | **0.8376** |
| Animation faces 2x | Lanczos | 72.54 | 70.01 | 0.9695 |
| | animevideov3, sigma 4, detail 1.25 | **78.15** | **73.06** | **0.9706** |
| Live-action restore 4x (320x134 source) | Lanczos | 28.66 | 27.02 | 0.8579 |
| | general-x4v3, sigma 4, detail 1.0 | **46.16** | **39.73** | **0.8692** |
| Live-action faces 2x | Lanczos | 74.59 | 72.32 | 0.9523 |
| | general-x4v3, sigma 2, detail 1.25 | **78.42** | **74.19** | 0.9508 |

Settings that push VMAF higher at the cost of VMAF-NEG (sigma 8 with detail 1.25 reaches VMAF 84–85 on faces) are rejected. They add sharpening-like energy rather than restoring the image.

### Interlaced sources: motion-compensated field reconstruction

On the interlaced city clip, combing and a diagonal moiré survived on the window-striped building in every version, which is what was posted on 2026-10-29. BWDIF (like YADIF) keeps one field and rebuilds the other *spatially* wherever anything moves. An aerial pan moves everywhere, so each frame was rebuilt from a 144-line field and the window rows aliased into diagonal bands. Plain weaving actually scored higher than BWDIF.

v1.0.23 keeps the first field untouched and rebuilds the missing lines from the same-parity field of the previous and the current frame. The two fields are aligned with OpenCV DIS optical flow and averaged at the half-way point. Scene cuts and occlusions fall back to a spatial estimate. Interlacing and field order are now measured with FFmpeg `idet` instead of trusting container flags. BWDIF remains the fallback if OpenCV is missing.

Results (CPU run of the real app pipeline, frame-aligned, all 90 frames):

| Interlaced city 2x | VMAF | VMAF-NEG | PSNR-Y |
|---|---:|---:|---:|
| Lanczos + BWDIF (harness baseline) | 42.41 | 39.03 | 25.39 |
| v1.0.22 Balanced (RealSR + BWDIF) | 44.74 | 41.54 | 25.26 |
| v1.0.22 NVIDIA RTX | 45.15 | 41.44 | 25.38 |
| v1.0.23 Fidelity Restore + BWDIF | 49.90 | 44.61 | 25.09 |
| **v1.0.23 Fidelity Restore + MC field reconstruction** | **65.00** | **60.27** | **26.75** |

Deinterlacer only (Lanczos 2x afterwards): weave 46.9, BWDIF 40.9, MC field reconstruction 53.1 VMAF. The missing lines alone reach 28.1 dB versus the reference, against 27.0 dB for weaving and 24.5 dB for BWDIF. DIS flow costs about 9 ms per SD frame on CPU.

### Full gate

`RUN_QUALITY_GATE.vbs` runs `tools/run_quality_gate.py` hidden. That covers the Lanczos-anchor screen, the six-clip benchmark through the real app pipeline (including RIFE 60 FPS, interlaced input, the RTX path and v1.0.22 rows), and the unit tests. Results: `_benchmarks/representative-v1020/report/results.json`, `_benchmarks/quality-gate.log`.

<!-- GATE_RESULTS -->

#### Verified v1.0.23 Quality Gate (RTX 5070 Ti, frame-aligned, 2026-12-08)

All 16 v1.0.23 presets across all 6 representative clips beat `baseline_lanczos` on **both** VMAF and VMAF-NEG (unit tests: 77/77 pass, 0 skipped):

| Case | Candidate | VMAF | Δ VMAF | VMAF-NEG | Δ VMAF-NEG | SSIM | PSNR | Time |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| `live_faces_2x` | `baseline_lanczos` | 74.44 | — | 72.24 | — | 0.9528 | 37.32 | 0.4s |
| | `pixelforge_balanced_live` | **79.76** | +5.32 | **75.25** | +3.01 | 0.9524 | 36.42 | 5.5s |
| | `pixelforge_quality_live` | **81.45** | +7.01 | **74.09** | +1.85 | 0.9494 | 35.37 | 5.8s |
| | `pixelforge_nvidia_live` | **76.16** | +1.72 | **73.84** | +1.60 | **0.9536** | **37.59** | 5.3s |
| | *v1.0.22 RealSR (`v1022_quality_live`)* | 73.74 | -0.70 | 71.86 | -0.38 | 0.9487 | 36.55 | 17.8s |
| `live_restore_4x` | `baseline_lanczos` | 28.63 | — | 26.96 | — | 0.8579 | 29.87 | 0.5s |
| | `pixelforge_balanced_restore` | **47.33** | +18.70 | **39.91** | +12.96 | **0.8683** | 29.57 | 2.9s |
| | `pixelforge_quality_restore` | **51.33** | +22.70 | **37.53** | +10.57 | 0.8564 | 28.39 | 2.9s |
| | `pixelforge_nvidia_restore` | **32.11** | +3.48 | **30.34** | +3.38 | 0.8654 | **30.17** | 5.5s |
| | *v1.0.22 RealSR JPEG (`v1022_quality_restore`)* | 33.94 | +5.31 | 32.14 | +5.19 | 0.8723 | 30.24 | 6.7s |
| `animation_faces_2x` | `baseline_lanczos` | 72.62 | — | 70.08 | — | 0.9696 | 39.54 | 0.8s |
| | `pixelforge_balanced_animation` | **79.21** | +6.59 | **73.17** | +3.09 | **0.9702** | 39.16 | 10.3s |
| | `pixelforge_quality_animation` | **80.86** | +8.24 | **72.06** | +1.98 | 0.9686 | 38.44 | 10.2s |
| | `pixelforge_nvidia_animation` | **73.86** | +1.25 | **71.21** | +1.13 | 0.9686 | 39.29 | 8.1s |
| | *v1.0.22 Real-CUGAN (`v1022_quality_animation`)* | 83.49 | +10.87 | 49.03 | -21.05 | 0.9488 | 31.75 | 7.4s |
| `animation_arch_2x` | `baseline_lanczos` | 64.77 | — | 62.32 | — | 0.8338 | 31.31 | 0.9s |
| | `pixelforge_balanced_animation` | **77.18** | +12.41 | **69.91** | +7.59 | **0.8370** | 30.97 | 9.7s |
| | `pixelforge_quality_animation` | **79.98** | +15.21 | **68.42** | +6.10 | 0.8321 | 30.21 | 9.0s |
| | `pixelforge_nvidia_animation` | **66.97** | +2.20 | **64.48** | +2.16 | 0.8366 | **31.38** | 7.5s |
| | *v1.0.22 Real-CUGAN (`v1022_balanced_animation`)* | 75.58 | +10.80 | 66.90 | +4.58 | 0.8300 | 30.12 | 4.8s |
| `motion_city_30_to_60` | `baseline_lanczos` | 49.35 | — | 46.75 | — | 0.8001 | 27.99 | 2.2s |
| | `pixelforge_balanced_live_60fps` | **62.08** | +12.73 | **57.03** | +10.28 | 0.8085 | 27.38 | 21.2s |
| | `pixelforge_nvidia_live_60fps` | **56.57** | +7.22 | **52.98** | +6.23 | **0.8118** | **27.93** | 9.2s |
| | *v1.0.22 RealSR 60fps (`v1022_balanced_live_60fps`)* | 58.22 | +8.87 | 54.99 | +8.24 | 0.8118 | 27.64 | 22.7s |
| `interlaced_city_30i` | `baseline_lanczos` | 42.41 | — | 39.03 | — | 0.7852 | 26.91 | 0.5s |
| | `pixelforge_balanced_live` | **65.03** | +22.62 | **60.25** | +21.22 | 0.8171 | 27.84 | 5.0s |
| | `pixelforge_nvidia_live` | **59.03** | +16.62 | **55.87** | +16.84 | **0.8192** | **28.18** | 5.8s |
| | *v1.0.22 RealSR (`v1022_balanced_live`)* | 59.96 | +17.55 | 57.00 | +17.97 | 0.7734 | 26.80 | 23.3s |

#### Tiered GPU Pipeline FPS Throughput Benchmark (RTX 5070 Ti 16 GB, Blackwell SM 12.0)

Steady-state inference (`restore-general-x4.onnx`, 640×360 → 2560×1440, 10 frames after warmup):
- DirectML (`tile=256`): **5.04 FPS** (198.3 ms/frame) [1.00×]
- DirectML (`tile=512`): **9.89 FPS** (101.1 ms/frame) [**1.96×**]
- CUDA 13 + cuDNN 9 (`tile=512`, `onnxruntime-gpu 1.32.0`): **12.11 FPS** (82.6 ms/frame) [**2.40×**] (mean abs diff vs DirectML: `9.25e-5`)

End-to-end 48-frame NVENC H.264 pipeline (including FFmpeg decode, inference, and encode):

| Clip (native 4×) | Sync DirectML (`tile=256`, CPU decode) | Async DirectML (`tile=512`, NVDEC, 4 MB pipes) | Async CUDA Worker (`tile=512`, NVDEC, incl. cold startup) |
|---|---:|---:|---:|
| `live_faces_2x` (640×268 → 2560×1072) | 6.14 FPS (7.82s) [1.00×] | **10.22 FPS** (4.70s) [**1.66×**] | 8.52 FPS (5.63s) [**1.39×**] |
| `animation_faces_2x` (960×408 → 3840×1632) | 3.99 FPS (12.02s) [1.00×] | **5.89 FPS** (8.15s) [**1.48×**] | 4.41 FPS (10.88s) [**1.11×**] |

## v1.0.20 representative-video run (superseded — frame-misaligned, do not quote)

The release run used six short, lossless reference clips covering live-action faces and texture, animation faces and architecture, 30-to-60 FPS motion, and interlaced motion. Each degraded H.264 source was processed at the reference dimensions by every applicable PixelForge profile and a conventional FFmpeg baseline. Full-reference VMAF, SSIM, and PSNR were calculated across the entire output, and comparison sheets were reviewed for obvious artifacts.

Hardware: Windows, NVIDIA GeForce RTX 5070 Ti. Software H.264 was used for every output so encoder behavior stayed comparable. Times are wall-clock measurements for the short test clips, not projected production render times.

| Test | Best PixelForge result | VMAF | Useful comparison | Measured conclusion |
|---|---:|---:|---:|---|
| Live-action faces, 2x | NVIDIA Standard | 66.12 | RealSR Max Detail: 64.02 | NVIDIA was about 7.5x faster than RealSR and had the best VMAF. |
| Compressed live-action detail, 4x | RealSR JPEG Max Detail | 26.69 | NVIDIA Standard: 26.35 | RealSR narrowly led VMAF; NVIDIA was about 2.9x faster and led SSIM/PSNR. |
| Animation faces, 2x | Real-CUGAN Max Detail | 58.21 | NVIDIA Ultra: 50.32 | Real-CUGAN recovered substantially more perceptual detail. |
| Animation architecture, 2x | Real-CUGAN Balanced | 48.56 | NVIDIA Ultra: 42.25 | Balanced narrowly beat Max Detail and materially beat Lanczos. |
| 30-to-60 FPS city motion, 2x | RealSR Balanced + RIFE | 47.36 | NVIDIA + RIFE: 45.59 | RealSR + RIFE led quality; NVIDIA + RIFE was about 2.8x faster. |
| Interlaced city motion, 2x | NVIDIA Standard | 36.77 | RealSR Balanced: 36.52 | NVIDIA slightly led VMAF and was about 8.4x faster. |

The animation sweep changed one shipping default: compatible RTX systems now use NVIDIA Ultra rather than clean-Ultra for animation. Real-CUGAN remains the quality-first animation choice. NVIDIA denoise/deblur are not forced during enlargement because the current VFX runtime rejects that combination; PixelForge keeps those operations limited to valid same-resolution work.

The result file is `_benchmarks/representative-v1020/report/results.json` with SHA-256 `7cd3dc02b6651be3d2826b50538384fbf441bf4a2227f65f8af610117b67efe9`. The benchmark media and generated outputs are intentionally excluded from the product and repository.

## Reference material and attribution

- Live-action: Blender Foundation's *Tears of Steel* 720p open-movie encode: <https://download.blender.org/demo/movies/ToS/tears_of_steel_720p.mov>
- Animation: Blender Foundation's *Sintel* 1080p open-movie encode. *Sintel* is shared under CC BY 3.0: <https://durian.blender.org/sharing/>
- Native 60 FPS and interlace tests: `city_4cif.y4m` from Xiph's Derf test-media collection: <https://media.xiph.org/video/derf/>
- Netflix Open Content was reviewed as the next HDR/10-bit corpus. Its professional HDR masters are intentionally not part of this short release run because downloading multi-gigabyte assets merely to imply HDR-trained restoration would overstate what the current models prove: <https://opencontent.netflix.com/home>

Xiph notes that its hosted sequences are believed freely redistributable but may carry individual restrictions; the benchmark keeps source acquisition explicit and does not redistribute the footage. The script never downloads reference media automatically.

## Reproduce or add a Topaz result

Prepare the `reference` and `degraded` folders described by `tools/benchmark_representative_video.py`, then run:

```powershell
python tools\benchmark_representative_video.py --corpus _benchmarks\representative-v1020 --force
```

To make a direct Topaz comparison, process the identical degraded input to the identical target dimensions in Topaz and place it at `<corpus>\topaz\<case>.mp4`. The harness will include it without special treatment. No Topaz installation or output was available for this release run, so no Topaz number is reported or inferred.

For matched stills, run:

```powershell
python tools\compare_topaz.py --reference reference.png --source degraded.png --pixelforge pixelforge.png --topaz topaz.png --output _benchmarks\topaz-match
```

Objective metrics do not prove that a result is subjectively better. Blind review is still required for hallucinated detail, face identity, text, temporal flicker, and motion artifacts. A future public claim must include multiple clips per category, exact versions and settings, render time, peak storage, and full-resolution crops.

## Research engines worth an optional future tier

- FlashVSR v1.1: Apache-2.0, streaming one-step diffusion VSR and a promising research direction. Its CUDA and block-sparse-attention build remains too fragile for the default Windows install.
- SeedVR2: Apache-2.0, high-quality one-step diffusion restoration with official inference weights. Its multi-gigabyte model and PyTorch/CUDA requirements belong in an optional download, not the base installer.

An experimental engine must pass installation rollback, VRAM preflight, tiled/chunked rendering, checkpoint/resume, color preservation, temporal tests, and license verification before appearing in the normal profile buttons. NVIDIA VFX VSR remains the optional production tier because it has a supported Windows runtime and consumer RTX path.
