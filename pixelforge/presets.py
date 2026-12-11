"""Profile presets for PixelForge AI.

v1.0.23: Balanced and Max Detail use the fidelity-restore engine (DirectML,
Y'CbCr path).  The v1.0.22 defaults (RealSR DF2K, Real-CUGAN, SRMD) lost to a
plain Lanczos resize once the benchmark's frame-alignment bug was fixed, and
Real-CUGAN visibly posterised CG/game footage, so they remain available only as
manual Advanced choices.
"""

from __future__ import annotations

MODEL_NATIVE_SCALES: dict[str, set[int]] = {
    "nvidia-rtx-vsr": {4},
    # Fidelity restore graphs (network + source-anchored detail head).
    "restore-general-x4": {4},
    "restore-natural-x4": {4},
    "restore-strong-x4": {4},
    "restore-anime-x4": {4},
    "span-photo-x4": {4},
    "span-modern-animation-x2": {2},
    "realesrgan-x4plus": {4},
    "realesrgan-x4plus-anime": {4},
    "realesr-animevideov3-x2": {2},
    "realesr-animevideov3-x3": {3},
    "realesr-animevideov3-x4": {4},
    "realsr-df2k": {4},
    "realsr-df2k-jpeg": {4},
    "waifu2x-cunet-noise3": {1, 2, 4},
    "waifu2x-cunet-noise1": {1, 2, 4},
    "waifu2x-anime-noise3": {1, 2, 4},
    "waifu2x-anime-noise1": {1, 2, 4},
    # Real-CUGAN
    "realcugan-se-x2-n0": {2},
    "realcugan-se-x2-n1": {2},
    "realcugan-se-x2-n3": {2},
    "realcugan-se-x3-n3": {3},
    "realcugan-se-x4-n3": {4},
    "realcugan-pro-x2-n3": {2},
    "realcugan-pro-x3-n3": {3},
    # SRMD
    "srmd-x2-n3": {2},
    "srmd-x2-n5": {2},
    "srmd-x3-n5": {3},
    "srmd-x4-n5": {4},
    "srmd-x4-n8": {4},
    "srmd-x4-nf": {4},
}

SPEED_LABELS = {
    "fast": "Fast Preview",
    "balanced": "Balanced",
    "quality": "Max Detail",
    "nvidia": "NVIDIA RTX",
}

CONTENT_LABELS = {
    "live": "People / camera",
    "animation": "Anime / game",
    "restore": "Old / noisy",
}

CONTENT_PICKER_COPY = {
    "live": "Phones, cameras, people, products, and real-world video.",
    "animation": "Animation, line art, anime, or game captures.",
    "restore": "Compressed, blocky, noisy, or older sources.",
}


def get_profile_preset(speed_name: str, content_name: str) -> dict[str, object]:
    """Return a tested, internally compatible preset without touching Tk state."""
    if speed_name not in {"fast", "balanced", "quality", "nvidia"}:
        raise ValueError(f"Unknown speed profile: {speed_name}")
    if content_name not in {"live", "animation", "restore"}:
        raise ValueError(f"Unknown content profile: {content_name}")

    preset: dict[str, object] = {
        "denoise": 0.0,
        "enable_color": False,
        "vibrance": 0.0,
        "contrast": 1.0,
        "brightness": 0.0,
        "saturation": 1.0,
        "gamma": 1.0,
        "enable_sharpen": False,
        "cas_strength": 0.20,
        "unsharp1": 0.0,
        "unsharp2": 0.0,
        "enable_interpolation": False,
        "auto_deinterlace": True,
        "target_fps": 30,
        "apply_final_scale": False,
        "rife_model": "rife-v4.25",
    }

    if speed_name == "fast":
        preset.update(image_format="jpg", encode_preset="veryfast", crf=21)
    elif speed_name == "nvidia":
        preset.update(image_format="png", encode_preset="slow", crf=15)
    elif speed_name == "quality":
        preset.update(image_format="png", encode_preset="slow", crf=15)
    else:
        preset.update(image_format="png", encode_preset="medium", crf=16)

    # Balanced/Max Detail choices and their detail strengths are gated by the
    # matched-source GPU screen (see QUALITY_BENCHMARK.md).  Every one must beat
    # Lanczos on VMAF *and* VMAF-NEG, so no profile wins by sharpening tricks.
    content_presets: dict[str, dict[str, tuple[str, int]]] = {
        "live": {
            "fast": ("span-photo-x4", 4),
            "balanced": ("restore-general-x4", 4),
            "quality": ("restore-natural-x4", 4),
            "nvidia": ("nvidia-rtx-vsr", 4),
        },
        "animation": {
            "fast": ("span-modern-animation-x2", 2),
            "balanced": ("restore-anime-x4", 4),
            "quality": ("restore-anime-x4", 4),
            "nvidia": ("nvidia-rtx-vsr", 4),
        },
        "restore": {
            "fast": ("srmd-x2-n5", 2),
            "balanced": ("restore-strong-x4", 4),
            "quality": ("restore-strong-x4", 4),
            "nvidia": ("nvidia-rtx-vsr", 4),
        },
    }
    model, scale = content_presets[content_name][speed_name]
    if scale not in MODEL_NATIVE_SCALES.get(model, {scale}):
        raise ValueError(f"Preset {speed_name}/{content_name} uses non-native scale {scale} for {model}")
    preset.update(model=model, scale=scale)
    if speed_name == "nvidia":
        preset["nvidia_vsr_mode"] = {
            "live": "auto-standard",
            "animation": "auto-standard",
            "restore": "auto-restore",
        }[content_name]
    # Detail strength per profile (-1 = the restore model's own default).
    preset["restore_detail"] = RESTORE_DETAIL.get((content_name, speed_name), -1.0)
    return preset


# Tested detail strengths for the fidelity-restore profiles.
RESTORE_DETAIL: dict[tuple[str, str], float] = {
    ("live", "balanced"): 1.0,
    ("live", "quality"): 1.25,
    ("animation", "balanced"): 1.25,
    ("animation", "quality"): 1.5,
    ("restore", "balanced"): 1.0,
    ("restore", "quality"): 1.25,
}
