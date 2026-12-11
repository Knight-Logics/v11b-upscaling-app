"""PixelForge AI - Video Upscaling Application.

Single-file desktop app for Real-ESRGAN / Real-CUGAN / SRMD / RealSR upscaling with configurable preprocessing,
sharpening, interpolation, scaling, encoding, and runtime estimation.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import importlib.util
import json
import math
import os
import ctypes
import platform
import re
import smtplib
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import traceback
import uuid
import webbrowser
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Callable
from email.mime.text import MIMEText
from pathlib import Path
from queue import Empty, Queue
from tkinter import BOTH, END, LEFT, RIGHT, W, X, Y, NW, filedialog, messagebox, simpledialog
from urllib.error import HTTPError, URLError
import http.server
import socketserver
from urllib.parse import urlencode, urlparse, parse_qs
from urllib.request import Request, urlopen
import tkinter as tk
from tkinter import ttk

try:
    import updater

    UPDATER_AVAILABLE = True
except Exception:
    updater = None
    UPDATER_AVAILABLE = False

try:
    import stripe

    STRIPE_AVAILABLE = True
except ImportError:
    stripe = None
    STRIPE_AVAILABLE = False

try:
    import certifi

    CERTIFI_AVAILABLE = True
except ImportError:
    certifi = None
    CERTIFI_AVAILABLE = False

try:
    import webview

    WEBVIEW_AVAILABLE = True
except Exception:
    webview = None
    WEBVIEW_AVAILABLE = False

try:
    from PIL import Image, ImageDraw, ImageStat, ImageTk

    PIL_AVAILABLE = True
except ImportError:
    PIL_AVAILABLE = False

if PIL_AVAILABLE:
    try:
        RESAMPLE_FILTER = Image.Resampling.LANCZOS
    except AttributeError:
        RESAMPLE_FILTER = Image.LANCZOS


MODEL_DETAILS = [
    (
        "restore-general-x4",
        "restore-general-x4 (Fidelity Restore 4x — people/camera, compression-aware, recommended)",
    ),
    (
        "restore-natural-x4",
        "restore-natural-x4 (Fidelity Restore 4x — keeps natural grain, max detail)",
    ),
    (
        "restore-strong-x4",
        "restore-strong-x4 (Fidelity Restore 4x — old/heavily compressed sources)",
    ),
    (
        "restore-anime-x4",
        "restore-anime-x4 (Fidelity Restore 4x — anime, game captures, CG)",
    ),
    (
        "nvidia-rtx-vsr",
        "nvidia-rtx-vsr (NVIDIA RTX Video Super Resolution Ultra — optional pack)",
    ),
    (
        "span-photo-x4",
        "span-photo-x4 (Modern SPAN photo/detail 4x — DirectML)",
    ),
    (
        "span-modern-animation-x2",
        "span-modern-animation-x2 (Modern animation restore 2x — DirectML)",
    ),
    (
        "realesrgan-x4plus",
        "realesrgan-x4plus (General real-world footage: natural videos/images)",
    ),
    (
        "realesrgan-x4plus-anime",
        "realesrgan-x4plus-anime (Anime illustrations/frames, lightweight anime model)",
    ),
    (
        "realesr-animevideov3-x4",
        "realesr-animevideov3-x4 (Anime video, highest anime-video detail)",
    ),
    (
        "realesr-animevideov3-x3",
        "realesr-animevideov3-x3 (Anime video, balanced quality/speed)",
    ),
    (
        "realesr-animevideov3-x2",
        "realesr-animevideov3-x2 (Anime video, fastest draft for animation)",
    ),
    (
        "realsr-df2k",
        "realsr-df2k (Real photos/camera footage: faces, natural scenes)",
    ),
    (
        "realsr-df2k-jpeg",
        "realsr-df2k-jpeg (Real photos + JPEG artifact removal)",
    ),
    (
        "waifu2x-cunet-noise3",
        "waifu2x-cunet-noise3 (2x/4x | Anime/art: highest quality, max denoise)",
    ),
    (
        "waifu2x-cunet-noise1",
        "waifu2x-cunet-noise1 (2x/4x | Anime/art: high quality, mild denoise)",
    ),
    (
        "waifu2x-anime-noise3",
        "waifu2x-anime-noise3 (2x/4x | Anime style: fast, max denoise)",
    ),
    (
        "waifu2x-anime-noise1",
        "waifu2x-anime-noise1 (2x/4x | Anime style: fastest, mild denoise)",
    ),
    (
        "realcugan-se-x2-n0",
        "realcugan-se-x2-n0 (Anime | Real-CUGAN SE 2x conservative detail)",
    ),
    (
        "realcugan-se-x2-n1",
        "realcugan-se-x2-n1 (Anime | Real-CUGAN SE 2x mild denoise — recommended)",
    ),
    (
        "realcugan-se-x2-n3",
        "realcugan-se-x2-n3 (Anime | Real-CUGAN SE 2x strong denoise)",
    ),
    (
        "realcugan-se-x3-n3",
        "realcugan-se-x3-n3 (Anime | Real-CUGAN SE 3x strong denoise)",
    ),
    (
        "realcugan-se-x4-n3",
        "realcugan-se-x4-n3 (Anime | Real-CUGAN SE 4x strong denoise)",
    ),
    (
        "realcugan-pro-x2-n3",
        "realcugan-pro-x2-n3 (Anime | Real-CUGAN Pro 2x strong denoise)",
    ),
    (
        "realcugan-pro-x3-n3",
        "realcugan-pro-x3-n3 (Anime | Real-CUGAN Pro 3x strong denoise)",
    ),
    (
        "srmd-x2-n5",
        "srmd-x2-n5 (Restore | SRMD 2x denoise 5 — fast noisy footage)",
    ),
    (
        "srmd-x4-n5",
        "srmd-x4-n5 (Restore | SRMD 4x denoise 5)",
    ),
    (
        "srmd-x4-n8",
        "srmd-x4-n8 (Restore | SRMD 4x denoise 8 — heavy compression)",
    ),
    (
        "srmd-x4-nf",
        "srmd-x4-nf (Restore | SRMD 4x no denoise)",
    ),
]
MODEL_OPTIONS = [key for key, _label in MODEL_DETAILS]
MODEL_KEY_TO_LABEL = {key: label for key, label in MODEL_DETAILS}
MODEL_LABEL_TO_KEY = {label: key for key, label in MODEL_DETAILS}

# RealSR model name map (key → realsr-ncnn-vulkan -n argument)
REALSR_MODEL_NAMES: dict[str, str] = {
    "realsr-df2k":      "models-DF2K",
    "realsr-df2k-jpeg": "models-DF2K_JPEG",
}

# Waifu2x model config map (key → (models_subdir, noise_level_str))
WAIFU2X_MODEL_CONFIGS: dict[str, tuple[str, str]] = {
    "waifu2x-cunet-noise3": ("models-cunet",                         "3"),
    "waifu2x-cunet-noise1": ("models-cunet",                         "1"),
    "waifu2x-anime-noise3": ("models-upconv_7_anime_style_art_rgb",  "3"),
    "waifu2x-anime-noise1": ("models-upconv_7_anime_style_art_rgb",  "1"),
}

# Ensure local package imports work for source runs and PyInstaller.
_APP_DIR = Path(__file__).resolve().parent
if str(_APP_DIR) not in sys.path:
    sys.path.insert(0, str(_APP_DIR))

# Native scales + presets live in pixelforge.presets (live footage never uses waifu2x).
from pixelforge.presets import (  # noqa: E402
    CONTENT_LABELS as PRESET_CONTENT_LABELS,
    CONTENT_PICKER_COPY,
    MODEL_NATIVE_SCALES,
    SPEED_LABELS as PRESET_SPEED_LABELS,
    get_profile_preset,
)
from pixelforge.compare import (  # noqa: E402
    align_before_after_images,
    build_compare_timestamp_plan,
    mean_luma,
    pick_default_filmstrip_pct,
)
from pixelforge.billing_client import (  # noqa: E402
    DEFAULT_KNIGHT_API,
    PIXELFORGE_PACKS,
    KnightAccountClient,
)
from pixelforge.engines import (  # noqa: E402
    ENGINE_COST_FACTORS,
    REALCUGAN_MODEL_CONFIGS,
    RIFE_MODEL_DETAILS as ENGINE_RIFE_MODEL_DETAILS,
    SRMD_MODEL_CONFIGS,
)
from pixelforge.onnx_upscale import (  # noqa: E402
    MODEL_CATALOG as ONNX_MODEL_CATALOG,
    RESTORE_CATALOG,
    OnnxUpscaler,
    RestoreUpscaler,
    select_optimal_tile_size,
)
from pixelforge.fidelity import matrix_for as fidelity_matrix_for  # noqa: E402
from pixelforge import deinterlace as mc_deinterlace  # noqa: E402
from pixelforge.fidelity import yuv_to_rgb as fidelity_yuv_to_rgb  # noqa: E402
from pixelforge.onnx_upscale import (  # noqa: E402
    NVIDIA_FUSION_CHROMA_MIX,
    NVIDIA_FUSION_DETAIL,
    FusionHead,
    nvidia_fusion_head_file,
)
from pixelforge.streaming import (  # noqa: E402
    STREAM_PIPE_BUFSIZE,
    run_streaming_pipeline,
)
from pixelforge.targets import OUTPUT_TARGETS, target_dimensions  # noqa: E402
from pixelforge.media import (  # noqa: E402
    VIDEO_CODEC_OPTIONS,
    available_ffmpeg_encoders,
    available_ffmpeg_hwaccels,
    color_metadata_args,
    deinterlace_filter,
    ensure_workspace_capacity,
    estimate_workspace_bytes,
    probe_media,
    video_decode_hwaccel_args,
    video_encode_args,
)
from pixelforge.quality import assess_quality  # noqa: E402
from pixelforge.nvidia import (  # noqa: E402
    NVIDIA_MODEL_KEY,
    NVIDIA_PACK_VERSION,
    NvidiaHardware,
    NvidiaWorker,
    activate_nvidia_pack,
    build_restore_worker_args,
    build_vsr_worker_args,
    detect_nvidia_hardware,
    discover_nvidia_worker,
    download_nvidia_pack,
    frame_rate_choice,
    install_nvidia_pack,
    nvidia_worker_command,
    nvidia_worker_supports_cuda_restore,
)

ENCODE_PRESETS = ["ultrafast", "superfast", "veryfast", "faster", "fast", "medium", "slow"]
IMAGE_FORMATS = ["png", "jpg"]
IMAGE_INPUT_SUFFIXES = {".png", ".jpg", ".jpeg", ".webp", ".bmp", ".tif", ".tiff"}
FPS_OPTIONS = [24, 30, 48, 60]
FRAME_RATE_TARGETS = ("Keep source", "Smooth 60 FPS")

INTERP_ENGINE_OPTIONS = ["RIFE (GPU — fast, high quality)", "minterpolate (CPU — slower, compatible)"]
INTERP_ENGINE_RIFE     = "RIFE (GPU — fast, high quality)"
INTERP_ENGINE_MINTERP  = "minterpolate (CPU — slower, compatible)"

# RIFE model options: key in rife-models/, label shown in UI (TNTwise newer models included)
RIFE_MODEL_DETAILS = list(ENGINE_RIFE_MODEL_DETAILS)
RIFE_MODEL_OPTIONS   = [key for key, _label in RIFE_MODEL_DETAILS]
RIFE_MODEL_KEY_TO_LABEL = {key: label for key, label in RIFE_MODEL_DETAILS}
RIFE_MODEL_LABEL_TO_KEY = {label: key for key, label in RIFE_MODEL_DETAILS}
TOKEN_PATTERN = re.compile(r"^(?:v11b[-_][A-Za-z0-9]{12,128}|v11b2\.[A-Za-z0-9_-]{10,600}\.[0-9a-f]{32})$")
APP_VERSION = "1.0.23"

# ---------------------------------------------------------------------------
# Legacy recovery token helpers (developer mode only)
# ---------------------------------------------------------------------------
def _get_recovery_hmac_secret() -> bytes | None:
    """Return an operator-supplied developer secret; never compile one into customer builds."""
    val = os.environ.get("V11B_RECOVERY_HMAC_SECRET", "").strip()
    if val:
        return val.encode()
    return None


def _build_recovery_token(paid_credits: int, email: str) -> str:
    """Generate a developer-only legacy recovery token."""
    secret = _get_recovery_hmac_secret()
    if not secret:
        raise RuntimeError("Legacy recovery codes are disabled in production builds.")
    payload = json.dumps(
        {"c": int(paid_credits), "e": (email or "").strip().lower(), "t": int(time.time()), "v": 2},
        separators=(",", ":"),
    )
    b64 = base64.urlsafe_b64encode(payload.encode()).rstrip(b"=").decode()
    sig = hmac.new(secret, b64.encode(), hashlib.sha256).hexdigest()[:32]
    return f"v11b2.{b64}.{sig}"


def _verify_recovery_token(token: str) -> dict | None:
    """Verify a signed recovery token. Returns the payload dict, or None if invalid."""
    secret = _get_recovery_hmac_secret()
    if not secret:
        return None
    parts = (token or "").split(".")
    if len(parts) != 3 or parts[0] != "v11b2":
        return None
    _, b64, given_sig = parts
    expected_sig = hmac.new(secret, b64.encode(), hashlib.sha256).hexdigest()[:32]
    if not hmac.compare_digest(expected_sig, given_sig):
        return None
    try:
        padded = b64 + "=" * (-len(b64) % 4)
        return json.loads(base64.urlsafe_b64decode(padded).decode())
    except Exception:
        return None
_NO_WINDOW = subprocess.CREATE_NO_WINDOW if sys.platform == "win32" else 0

# Prefer bundled runtime files from PyInstaller extraction (_MEIPASS), then fall back
# to the app folder when running from source or with sidecar tools.
_APP_DIR: Path = Path(sys.executable).parent if getattr(sys, "frozen", False) else Path(__file__).parent
_BUNDLE_DIR: Path = Path(getattr(sys, "_MEIPASS", _APP_DIR))


def _persistent_data_dir() -> Path:
    appdata_root = (os.environ.get("APPDATA") or "").strip()
    if appdata_root:
        data_dir = Path(appdata_root) / "KnightLogics" / "PixelForgeAI"
    else:
        data_dir = _APP_DIR / "user_data"
    data_dir.mkdir(parents=True, exist_ok=True)
    return data_dir


_PERSISTENT_DATA_DIR: Path = _persistent_data_dir()


def _migrate_legacy_data_file(new_path: Path, legacy_candidates: list[Path]) -> None:
    if new_path.exists():
        return
    for legacy_path in legacy_candidates:
        if not legacy_path.exists() or not legacy_path.is_file():
            continue
        try:
            new_path.write_text(legacy_path.read_text(encoding="utf-8"), encoding="utf-8")
            return
        except Exception:
            continue


def _parse_env_file(path: Path) -> dict[str, str]:
    data: dict[str, str] = {}
    try:
        text = path.read_text(encoding="utf-8")
    except Exception:
        return data
    for raw in text.splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        if key:
            data[key] = value
    return data


def _upsert_env_file(path: Path, updates: dict[str, str]) -> None:
    existing: dict[str, str] = _parse_env_file(path)
    existing.update({k: str(v) for k, v in updates.items()})
    lines = [
        "# PixelForge AI billing/runtime config",
        "# Auto-managed by Billing Debug / Test Mode",
    ]
    for key in sorted(existing.keys()):
        lines.append(f"{key}={existing[key]}")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def _load_runtime_env_overrides() -> None:
    appdata_root = Path(os.environ.get("APPDATA", "").strip()) if os.environ.get("APPDATA") else None
    candidates: list[Path] = [
        _APP_DIR / ".env",
        _APP_DIR / "billing.env",
    ]
    if appdata_root:
        candidates.extend(
            [
                appdata_root / "KnightLogics" / "shared_billing.env",
                appdata_root / "KnightLogics" / "PixelForgeAI" / "billing.env",
                appdata_root / "KnightLogics" / "PixelForgeAI" / "billing_dev.env",
            ]
        )

    for candidate in candidates:
        if not candidate.exists() or not candidate.is_file():
            continue
        for key, value in _parse_env_file(candidate).items():
            if key not in os.environ or not str(os.environ.get(key, "")).strip():
                os.environ[key] = value


def _env_first(keys: list[str], default: str = "") -> str:
    for key in keys:
        value = str(os.environ.get(key, "")).strip()
        if value:
            return value
    return default


def _env_is_truthy(value: str) -> bool:
    return str(value or "").strip().lower() in {"1", "true", "yes", "on"}


def _is_loopback_url(url: str) -> bool:
    try:
        parsed = urlparse((url or "").strip())
    except Exception:
        return False
    return (parsed.hostname or "").strip().lower() in {"127.0.0.1", "localhost", "::1"}


_load_runtime_env_overrides()

# ---------------------------------------------------------------------------
# Payment result HTML pages (served by local intercept server)
# ---------------------------------------------------------------------------
_PAYMENT_SUCCESS_HTML = b"""<!DOCTYPE html><html lang="en">
<head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Payment Successful</title>
<style>
  body{margin:0;min-height:100vh;display:flex;align-items:center;justify-content:center;
       background:#0a1220;font-family:'Segoe UI',Arial,sans-serif;color:#e6f0ff;}
  .card{background:#0e1c30;border:1px solid #2b4870;border-radius:16px;
        padding:48px 60px;text-align:center;max-width:460px;box-shadow:0 8px 32px rgba(0,0,0,.4);}
  .icon{font-size:64px;margin-bottom:16px;}
  h1{font-size:26px;margin:0 0 12px;color:#7df6c7;}
  p{color:#abd4ff;font-size:15px;margin:0 0 8px;line-height:1.6;}
  .sub{color:#5a7aaa;font-size:13px;margin-top:20px;}
</style></head>
<body><div class="card">
  <div class="icon">&#10003;</div>
  <h1>Payment Successful!</h1>
  <p>Your credits are being added to your account.</p>
  <p>Return to <strong>PixelForge AI</strong> &mdash; it will confirm automatically.</p>
  <p class="sub">You may close this window.</p>
</div></body></html>"""

_PAYMENT_CANCEL_HTML = b"""<!DOCTYPE html><html lang="en">
<head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Payment Cancelled</title>
<style>
  body{margin:0;min-height:100vh;display:flex;align-items:center;justify-content:center;
       background:#0a1220;font-family:'Segoe UI',Arial,sans-serif;color:#e6f0ff;}
  .card{background:#0e1c30;border:1px solid #2b4870;border-radius:16px;
        padding:48px 60px;text-align:center;max-width:460px;box-shadow:0 8px 32px rgba(0,0,0,.4);}
  .icon{font-size:64px;margin-bottom:16px;}
  h1{font-size:24px;margin:0 0 12px;color:#f0c060;}
  p{color:#abd4ff;font-size:15px;margin:0;line-height:1.6;}
</style></head>
<body><div class="card">
  <div class="icon">&#8629;</div>
  <h1>Payment Cancelled</h1>
  <p>No charges were made.<br>Close this window and try again from PixelForge AI.</p>
</div></body></html>"""


class _PaymentResultServer:
    """Tiny localhost HTTP server that intercepts the Stripe checkout redirect.

    Stripe redirects to http://127.0.0.1:<port>/payment_success?session_id=...
    after a successful payment. The server serves a nice HTML page in the checkout
    window and queues the session_id back to the main app for auto-confirmation.
    """

    def __init__(self) -> None:
        self.result_queue: Queue[dict] = Queue()
        self._server: socketserver.TCPServer | None = None
        self._thread: threading.Thread | None = None
        self.port: int = 0

    def start(self) -> int:
        """Start the server in a daemon thread. Returns the bound port."""
        result_queue = self.result_queue

        class _Handler(http.server.BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                try:
                    parsed = urlparse(self.path)
                    qs = parse_qs(parsed.query)
                    if parsed.path == "/payment_success":
                        session_id = (qs.get("session_id", [""])[0] or "").strip()
                        result_queue.put({"status": "success", "session_id": session_id})
                        body = _PAYMENT_SUCCESS_HTML
                    elif parsed.path == "/payment_cancel":
                        result_queue.put({"status": "cancel"})
                        body = _PAYMENT_CANCEL_HTML
                    else:
                        self.send_response(404)
                        self.end_headers()
                        return
                    self.send_response(200)
                    self.send_header("Content-Type", "text/html; charset=utf-8")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                except Exception:
                    pass

            def log_message(self, *args: object) -> None:
                pass  # suppress server stdout

        srv = socketserver.TCPServer(("127.0.0.1", 0), _Handler)
        srv.allow_reuse_address = True
        self._server = srv
        self.port = srv.server_address[1]
        self._thread = threading.Thread(target=srv.serve_forever, name="payment-result-server", daemon=True)
        self._thread.start()
        return self.port

    def stop(self) -> None:
        try:
            if self._server:
                self._server.shutdown()
        except Exception:
            pass


def _resolve_runtime_path(relative_path: str) -> Path:
    bundle_candidate = _BUNDLE_DIR / relative_path
    if bundle_candidate.exists():
        return bundle_candidate
    app_candidate = _APP_DIR / relative_path
    if app_candidate.exists():
        return app_candidate
    return bundle_candidate


_REALESRGAN_EXE: Path = _resolve_runtime_path("realesrgan-ncnn-vulkan.exe")
_REALESRGAN_MODELS_DIR: Path = _resolve_runtime_path("models")

_REALSR_EXE: Path = _resolve_runtime_path("realsr-ncnn-vulkan.exe")
_REALSR_MODELS_DIR: Path = _resolve_runtime_path("realsr-models")

_WAIFU2X_EXE: Path = _resolve_runtime_path("waifu2x-ncnn-vulkan.exe")
_WAIFU2X_MODELS_DIR: Path = _resolve_runtime_path("waifu2x-models")

_RIFE_EXE: Path = _resolve_runtime_path("rife-ncnn-vulkan.exe")
_RIFE_MODELS_DIR: Path = _resolve_runtime_path("rife-models")

_REALCUGAN_EXE: Path = _resolve_runtime_path("realcugan-ncnn-vulkan.exe")
_REALCUGAN_MODELS_DIR: Path = _resolve_runtime_path("realcugan-models")

_SRMD_EXE: Path = _resolve_runtime_path("srmd-ncnn-vulkan.exe")
_SRMD_MODELS_DIR: Path = _resolve_runtime_path("models-srmd")

_ONNX_MODELS_DIR: Path = _resolve_runtime_path("onnx-models")


def _configure_stripe_tls_bundle() -> None:
    if not STRIPE_AVAILABLE:
        return

    candidates: list[Path] = []
    if CERTIFI_AVAILABLE:
        try:
            candidates.append(Path(certifi.where()))
        except Exception:
            pass

    candidates.extend(
        [
            _resolve_runtime_path("stripe/data/ca-certificates.crt"),
            _resolve_runtime_path("certifi/cacert.pem"),
            _APP_DIR / "ca-certificates.crt",
            _APP_DIR / "cacert.pem",
        ]
    )

    for candidate in candidates:
        try:
            if candidate and candidate.exists() and candidate.is_file():
                stripe.ca_bundle_path = str(candidate)
                os.environ["SSL_CERT_FILE"] = str(candidate)
                return
        except Exception:
            continue


def _run_checkout_window_only(checkout_url: str) -> int:
    url = (checkout_url or "").strip()
    if not url:
        print("[ERROR] Missing checkout URL for checkout-window mode.")
        return 2
    if not WEBVIEW_AVAILABLE:
        print("[ERROR] pywebview runtime is unavailable in checkout-window mode.")
        return 3
    try:
        webview.create_window("PixelForge AI Checkout", url, width=1100, height=820, min_size=(900, 680))
        webview.start(debug=False, private_mode=False)
        return 0
    except Exception as exc:
        print(f"[ERROR] Failed to open checkout window: {exc}")
        return 1


def _get_checkout_window_arg(argv: list[str]) -> str | None:
    if len(argv) >= 3 and argv[1] == "--checkout-window":
        return argv[2]
    for arg in argv[1:]:
        if arg.startswith("--checkout-window="):
            return arg.split("=", 1)[1]
    return None


def is_valid_paid_access_token(token: str) -> bool:
    return bool(TOKEN_PATTERN.fullmatch(token or ""))


class BillingStore:
    def __init__(self, storage_file: Path, audit_file: Path | None = None):
        self.storage_file = storage_file
        self.audit_file = audit_file or (self.storage_file.parent / "billing_audit.jsonl")
        self._lock = threading.Lock()
        self.storage_file.parent.mkdir(parents=True, exist_ok=True)
        self.audit_file.parent.mkdir(parents=True, exist_ok=True)
        if not self.storage_file.exists():
            self._write(
                {
                    "tokens": {},
                    "processed_purchase_ids": [],
                    "free_trial_claims": {},
                    "emails": {},
                    "recovery_log": {},
                    "credit_codes": {},
                    "redeemed_codes": {},
                }
            )

    def _read(self) -> dict:
        try:
            payload = json.loads(self.storage_file.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            payload = {}
        payload.setdefault("tokens", {})
        payload.setdefault("processed_purchase_ids", [])
        payload.setdefault("free_trial_claims", {})
        payload.setdefault("emails", {})
        payload.setdefault("recovery_log", {})
        payload.setdefault("credit_codes", {})
        payload.setdefault("redeemed_codes", {})
        return payload

    def _write(self, payload: dict) -> None:
        self.storage_file.write_text(json.dumps(payload, indent=2), encoding="utf-8")

    @staticmethod
    def _utc_now() -> str:
        return datetime.now(UTC).isoformat().replace("+00:00", "Z")

    def _audit(self, event_type: str, details: dict) -> None:
        entry = {"timestamp": self._utc_now(), "event": event_type, **details}
        with self.audit_file.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(entry) + "\n")

    def _get_token_record(self, payload: dict, token: str) -> dict:
        tokens = payload.setdefault("tokens", {})
        record = tokens.get(token)
        if not isinstance(record, dict):
            record = {
                "credits": 0,
                "paid_credits": 0,
                "free_trial_total": 0,
                "free_trial_remaining": 0,
                "email": "",
                "created_at": self._utc_now(),
                "last_updated_at": self._utc_now(),
            }
            tokens[token] = record
        record["paid_credits"] = max(0, int(record.get("paid_credits", record.get("credits", 0))))
        record["free_trial_total"] = max(0, int(record.get("free_trial_total", 0)))
        record["free_trial_remaining"] = max(0, int(record.get("free_trial_remaining", 0)))
        record["free_trial_remaining"] = min(record["free_trial_remaining"], record["free_trial_total"])
        record["credits"] = int(record.get("paid_credits", 0)) + int(record.get("free_trial_remaining", 0))
        return record

    def get_status(self, token: str) -> dict:
        with self._lock:
            payload = self._read()
            record = self._get_token_record(payload, token)
            self._write(payload)
            return {
                "credits": int(record.get("credits", 0)),
                "paid_credits": int(record.get("paid_credits", 0)),
                "free_trial_total": int(record.get("free_trial_total", 0)),
                "free_trial_remaining": int(record.get("free_trial_remaining", 0)),
                "email_linked": bool(record.get("email")),
                "linked_email": str(record.get("email") or ""),
            }

    def add_credits(self, token: str, credits: int, source: str = "manual") -> int:
        if credits <= 0:
            raise ValueError("credits must be > 0")
        with self._lock:
            payload = self._read()
            record = self._get_token_record(payload, token)
            record["paid_credits"] = int(record.get("paid_credits", 0)) + credits
            record["credits"] = int(record.get("paid_credits", 0)) + int(record.get("free_trial_remaining", 0))
            record["last_updated_at"] = self._utc_now()
            self._write(payload)
            self._audit("credits_added", {"token": token, "delta": credits, "source": source, "balance": record["credits"]})
            return int(record["credits"])

    def consume_credits(self, token: str, cost: int, source: str = "render") -> tuple[bool, int]:
        if cost <= 0:
            raise ValueError("cost must be > 0")
        with self._lock:
            payload = self._read()
            record = self._get_token_record(payload, token)
            paid = int(record.get("paid_credits", 0))
            free_trial = int(record.get("free_trial_remaining", 0))
            current_total = paid + free_trial
            if current_total < cost:
                return False, current_total

            remaining_cost = cost
            if free_trial > 0:
                consume_free = min(free_trial, remaining_cost)
                record["free_trial_remaining"] = free_trial - consume_free
                remaining_cost -= consume_free
            if remaining_cost > 0:
                record["paid_credits"] = paid - remaining_cost

            record["credits"] = int(record.get("paid_credits", 0)) + int(record.get("free_trial_remaining", 0))
            record["last_updated_at"] = self._utc_now()
            self._write(payload)
            self._audit("credits_consumed", {"token": token, "delta": -cost, "source": source, "balance": record["credits"]})
            return True, int(record["credits"])

    def restore_credits(self, token: str, credits: int, source: str = "render_refund") -> int:
        return self.add_credits(token, credits, source=source)

    def set_paid_credits(self, token: str, credits: int, source: str = "admin_reset") -> int:
        credits = max(0, int(credits))
        with self._lock:
            payload = self._read()
            record = self._get_token_record(payload, token)
            record["paid_credits"] = credits
            record["credits"] = int(record.get("paid_credits", 0)) + int(record.get("free_trial_remaining", 0))
            record["last_updated_at"] = self._utc_now()
            self._write(payload)
            self._audit("credits_set", {"token": token, "source": source, "balance": record["credits"]})
            return int(record["credits"])

    def claim_free_trial(self, token: str, claim_key: str, credits: int, source: str = "free_trial") -> tuple[bool, int]:
        if credits <= 0:
            raise ValueError("credits must be > 0")
        if not claim_key:
            raise ValueError("claim_key is required")
        with self._lock:
            payload = self._read()
            claims = payload.setdefault("free_trial_claims", {})
            record = self._get_token_record(payload, token)
            if claim_key in claims:
                self._write(payload)
                return False, int(record.get("free_trial_remaining", 0))
            record["free_trial_total"] = int(record.get("free_trial_total", 0)) + credits
            record["free_trial_remaining"] = int(record.get("free_trial_remaining", 0)) + credits
            record["credits"] = int(record.get("paid_credits", 0)) + int(record.get("free_trial_remaining", 0))
            record["last_updated_at"] = self._utc_now()
            claims[claim_key] = {
                "token": token,
                "claimed_at": self._utc_now(),
                "credits": credits,
                "source": source,
            }
            self._write(payload)
            self._audit(
                "free_trial_claimed",
                {
                    "token": token,
                    "claim_key": claim_key,
                    "delta": credits,
                    "balance": int(record.get("credits", 0)),
                    "free_trial_remaining": int(record.get("free_trial_remaining", 0)),
                    "source": source,
                },
            )
            return True, int(record.get("free_trial_remaining", 0))

    def link_email(self, token: str, email: str) -> tuple[bool, str]:
        email = (email or "").strip().lower()
        if not email or "@" not in email:
            return False, "Enter a valid email address."
        with self._lock:
            payload = self._read()
            emails = payload.setdefault("emails", {})
            existing_token = emails.get(email)
            if existing_token and existing_token != token:
                return False, "That email is already linked to a different access code."
            emails[email] = token
            record = self._get_token_record(payload, token)
            record["email"] = email
            record["last_updated_at"] = self._utc_now()
            self._write(payload)
            self._audit("email_linked", {"token": token, "email": email})
            return True, "Email linked successfully."

    def get_token_by_email(self, email: str) -> str | None:
        email = (email or "").strip().lower()
        with self._lock:
            payload = self._read()
            return payload.get("emails", {}).get(email)

    def record_recovery_sent(self, email: str) -> None:
        email = (email or "").strip().lower()
        with self._lock:
            payload = self._read()
            payload.setdefault("recovery_log", {})[email] = self._utc_now()
            self._write(payload)

    def upsert_credit_code(self, code: str, credits: int, active: bool = True) -> None:
        code_key = (code or "").strip().upper()
        if not code_key:
            raise ValueError("Code is required")
        if credits <= 0:
            raise ValueError("credits must be > 0")
        with self._lock:
            payload = self._read()
            payload.setdefault("credit_codes", {})[code_key] = {
                "credits": int(credits),
                "active": bool(active),
                "updated_at": self._utc_now(),
            }
            self._write(payload)
            self._audit("credit_code_upserted", {"code": code_key, "credits": int(credits), "active": bool(active)})

    def set_code_active(self, code: str, active: bool) -> None:
        code_key = (code or "").strip().upper()
        with self._lock:
            payload = self._read()
            code_record = payload.setdefault("credit_codes", {}).get(code_key)
            if isinstance(code_record, dict):
                code_record["active"] = bool(active)
                code_record["updated_at"] = self._utc_now()
                self._write(payload)
                self._audit("credit_code_state", {"code": code_key, "active": bool(active)})

    def redeem_credit_code(self, token: str, code: str) -> tuple[bool, int, str]:
        code_key = (code or "").strip().upper()
        if not code_key:
            return False, 0, "Enter a credit code first."
        with self._lock:
            payload = self._read()
            code_record = payload.setdefault("credit_codes", {}).get(code_key)
            if not isinstance(code_record, dict):
                return False, 0, "Code not found."
            if not bool(code_record.get("active", False)):
                return False, 0, "Code is inactive."

            redeemed_codes = payload.setdefault("redeemed_codes", {})
            redeemed_by_token = redeemed_codes.setdefault(token, [])
            if code_key in redeemed_by_token:
                return False, int(self._get_token_record(payload, token).get("credits", 0)), "Code already redeemed for this account."

            credits = int(code_record.get("credits", 0) or 0)
            if credits <= 0:
                return False, 0, "Code has no credits configured."

            record = self._get_token_record(payload, token)
            record["paid_credits"] = int(record.get("paid_credits", 0)) + credits
            record["credits"] = int(record.get("paid_credits", 0)) + int(record.get("free_trial_remaining", 0))
            record["last_updated_at"] = self._utc_now()
            redeemed_by_token.append(code_key)
            self._write(payload)
            self._audit("credit_code_redeemed", {"token": token, "code": code_key, "delta": credits, "balance": int(record.get("credits", 0))})
            return True, int(record.get("credits", 0)), f"Redeemed {credits} credits from {code_key}."

    def is_purchase_processed(self, purchase_id: str) -> bool:
        with self._lock:
            payload = self._read()
            return purchase_id in payload.setdefault("processed_purchase_ids", [])

    def apply_purchase_once(self, purchase_id: str, token: str, credits: int, source: str = "stripe_checkout") -> tuple[bool, int]:
        if credits <= 0:
            raise ValueError("credits must be > 0")
        with self._lock:
            payload = self._read()
            processed = payload.setdefault("processed_purchase_ids", [])
            record = self._get_token_record(payload, token)
            if purchase_id in processed:
                self._write(payload)
                return True, int(record.get("credits", 0))
            record["paid_credits"] = int(record.get("paid_credits", 0)) + credits
            record["credits"] = int(record.get("paid_credits", 0)) + int(record.get("free_trial_remaining", 0))
            record["last_updated_at"] = self._utc_now()
            processed.append(purchase_id)
            self._write(payload)
            self._audit("credits_added", {"token": token, "delta": credits, "source": source, "balance": record["credits"]})
            self._audit("purchase_marked_processed", {"purchase_id": purchase_id})
            return False, int(record["credits"])


class EmbeddedBillingBackend:
    def __init__(self, store: BillingStore):
        self.store = store
        self._local_reservations: dict[str, tuple[str, int]] = {}
        _configure_stripe_tls_bundle()
        self.stripe_secret_key = _env_first(
            [
                "V11B_STRIPE_SECRET_KEY",
                "STRIPE_SECRET_KEY",
                "PIXELFORGE_STRIPE_SECRET_KEY",
                "VIDEOFORGE_STRIPE_SECRET_KEY",
                "DISPLAY_CONTROL_PLUS_STRIPE_SECRET_KEY",
                "KNIGHTLOGICS_STRIPE_SECRET_KEY",
            ]
        )
        success_url_default = "https://knightlogics.com/?v11b_payment=success&session_id={CHECKOUT_SESSION_ID}"
        cancel_url_default = "https://knightlogics.com/?v11b_payment=cancel"
        self.success_url = (
            _env_first(
                [
                    "V11B_STRIPE_SUCCESS_URL",
                    "STRIPE_SUCCESS_URL",
                    "PIXELFORGE_STRIPE_SUCCESS_URL",
                    "VIDEOFORGE_STRIPE_SUCCESS_URL",
                    "DISPLAY_CONTROL_PLUS_STRIPE_SUCCESS_URL",
                ],
                success_url_default,
            )
        ).strip()
        self.cancel_url = (
            _env_first(
                [
                    "V11B_STRIPE_CANCEL_URL",
                    "STRIPE_CANCEL_URL",
                    "PIXELFORGE_STRIPE_CANCEL_URL",
                    "VIDEOFORGE_STRIPE_CANCEL_URL",
                    "DISPLAY_CONTROL_PLUS_STRIPE_CANCEL_URL",
                ],
                cancel_url_default,
            )
        ).strip()
        self.allow_loopback_redirect_urls = _env_is_truthy(
            _env_first(["V11B_STRIPE_ALLOW_LOCALHOST_URLS", "STRIPE_ALLOW_LOCALHOST_URLS"], "0")
        )
        if not self.allow_loopback_redirect_urls:
            if _is_loopback_url(self.success_url):
                self.success_url = success_url_default
            if _is_loopback_url(self.cancel_url):
                self.cancel_url = cancel_url_default
        self.stripe_mode = "test" if self.stripe_secret_key.startswith("sk_test_") else "live"
        self.currency = _env_first(["V11B_STRIPE_CURRENCY", "STRIPE_CURRENCY", "PIXELFORGE_STRIPE_CURRENCY"], "usd").lower()
        self.price_per_credit_cents = max(
            1,
            int(
                _env_first(
                    [
                        "V11B_PRICE_PER_CREDIT_CENTS",
                        "STRIPE_PRICE_1_CREDIT_CENTS",
                        "PIXELFORGE_PRICE_PER_CREDIT_CENTS",
                    ],
                    "28",
                )
            ),
        )
        self.max_checkout_credits = max(
            1,
            int(_env_first(["V11B_MAX_CHECKOUT_CREDITS", "MAX_CHECKOUT_CREDITS", "PIXELFORGE_MAX_CHECKOUT_CREDITS"], "500")),
        )
        if STRIPE_AVAILABLE and self.stripe_secret_key:
            stripe.api_key = self.stripe_secret_key

    def stripe_configured(self) -> bool:
        return bool(STRIPE_AVAILABLE and self.stripe_secret_key)

    def get_status(self, token: str) -> dict:
        return self.store.get_status(token)

    def reserve_credits(self, token: str, credits: int, metadata: dict | None = None) -> dict:
        status = self.store.get_status(token)
        if int(status.get("credits", 0)) < int(credits):
            return {
                **status,
                "ok": False,
                "payment_required": True,
                "error": "Not enough credits for this render.",
            }
        reservation_id = f"local_{uuid.uuid4().hex}"
        self._local_reservations[reservation_id] = (token, int(credits))
        return {**status, "ok": True, "reservation_id": reservation_id, "reserved_credits": int(credits)}

    def commit_reservation(self, token: str, reservation_id: str) -> dict:
        reservation = self._local_reservations.pop(reservation_id, None)
        if reservation is None:
            return {"ok": False, "error": "Local render reservation was not found."}
        reserved_token, credits = reservation
        if reserved_token != token:
            return {"ok": False, "error": "Local render reservation does not match this account."}
        consumed, balance = self.store.consume_credits(token, credits, source="v11b_render_complete")
        return {
            **self.store.get_status(token),
            "ok": consumed,
            "credits": balance,
            "committed": consumed,
            "committed_credits": credits if consumed else 0,
        }

    def release_reservation(self, token: str, reservation_id: str) -> dict:
        reservation = self._local_reservations.pop(reservation_id, None)
        return {
            **self.store.get_status(token),
            "ok": reservation is not None,
            "released": reservation is not None,
            "already_processed": reservation is None,
        }

    def record_event(self, event_name: str, metadata: dict | None = None) -> dict:
        return {"ok": True, "recorded": False, "event_name": event_name}

    def create_checkout_session(
        self,
        token: str,
        credits: int,
        charge_cents: int | None = None,
        package_name: str | None = None,
        success_url_override: str | None = None,
        cancel_url_override: str | None = None,
    ) -> dict:
        if not self.stripe_configured():
            raise RuntimeError("Stripe is not configured in this app environment yet.")
        if not is_valid_paid_access_token(token):
            raise RuntimeError("Invalid token format.")
        if credits <= 0 or credits > self.max_checkout_credits:
            raise RuntimeError(f"Credits must be between 1 and {self.max_checkout_credits}.")

        normalized_charge_cents: int | None = None
        if charge_cents is not None:
            normalized_charge_cents = max(1, int(charge_cents))

        unit_amount = self.price_per_credit_cents if normalized_charge_cents is None else normalized_charge_cents
        quantity = credits if normalized_charge_cents is None else 1
        item_name = "v11b Processing Credit" if not package_name else f"{package_name} Package"
        item_description = "Credits used to run local AI video upscaling jobs"

        session = stripe.checkout.Session.create(
            mode="payment",
            success_url=success_url_override or self.success_url,
            cancel_url=cancel_url_override or self.cancel_url,
            client_reference_id=token[:200],
            line_items=[
                {
                    "price_data": {
                        "currency": self.currency,
                        "product_data": {
                            "name": item_name,
                            "description": item_description,
                        },
                        "unit_amount": unit_amount,
                    },
                    "quantity": quantity,
                }
            ],
            metadata={
                "token": token,
                "credits": str(credits),
                "kind": "v11b_processing_credit",
                "package_name": str(package_name or ""),
                "charge_cents": str(normalized_charge_cents or ""),
            },
        )
        return {"url": str(session.url), "session_id": str(session.id)}

    def confirm_checkout_session(self, session_id: str) -> dict:
        if not self.stripe_configured():
            raise RuntimeError("Stripe is not configured in this app environment yet.")
        session = stripe.checkout.Session.retrieve(session_id)

        def _field(obj, key: str, default=None):
            if isinstance(obj, dict):
                return obj.get(key, default)
            try:
                return getattr(obj, key)
            except Exception:
                return default

        payment_status = str(_field(session, "payment_status", "") or "").strip().lower()
        if payment_status != "paid":
            raise RuntimeError("Checkout session is not paid yet.")

        metadata_raw = _field(session, "metadata", {}) or {}
        if isinstance(metadata_raw, dict):
            metadata = metadata_raw
        elif hasattr(metadata_raw, "to_dict_recursive"):
            metadata = metadata_raw.to_dict_recursive() or {}
        elif hasattr(metadata_raw, "items"):
            metadata = dict(metadata_raw.items())
        else:
            metadata = {}
        token = str(metadata.get("token") or _field(session, "client_reference_id", "") or "").strip()
        credits = int(metadata.get("credits") or "0")
        if credits <= 0:
            credits = self._infer_credits_for_paid_session(session_id, session, metadata)
        if credits <= 0:
            raise RuntimeError("Could not determine purchased credits for this paid checkout session.")
        purchase_id = str(_field(session, "id", "") or "")
        already_processed, balance = self.store.apply_purchase_once(purchase_id, token, credits)
        return {
            "ok": True,
            "session_id": session_id,
            "token": token,
            "credited_credits": credits,
            "already_processed": already_processed,
            "status": self.store.get_status(token),
            "balance": balance,
        }

    def _infer_credits_for_paid_session(self, session_id: str, session, metadata: dict) -> int:
        """Best-effort fallback when Stripe metadata lacks explicit credits."""
        package_hint = str(metadata.get("package_name") or "")
        package_match = re.search(r"(\d+)", package_hint)
        if package_match:
            return max(0, int(package_match.group(1)))

        def _field(obj, key: str, default=None):
            if isinstance(obj, dict):
                return obj.get(key, default)
            try:
                return getattr(obj, key)
            except Exception:
                return default

        try:
            line_items = stripe.checkout.Session.list_line_items(session_id, limit=10)
            data_items = _field(line_items, "data", []) or []
            for item in data_items:
                description = str(_field(item, "description", "") or "")
                desc_match = re.search(r"(\d+)\s+credits?", description, re.IGNORECASE)
                if desc_match:
                    return max(0, int(desc_match.group(1)))

                price_obj = _field(item, "price", {}) or {}
                unit_amount = int(_field(price_obj, "unit_amount", 0) or 0)
                quantity = int(_field(item, "quantity", 0) or 0)
                if unit_amount > 0 and quantity > 0 and unit_amount == self.price_per_credit_cents:
                    return quantity
        except Exception:
            pass

        amount_total = int(_field(session, "amount_total", 0) or 0)
        if amount_total > 0 and self.price_per_credit_cents > 0:
            return max(1, int(round(amount_total / self.price_per_credit_cents)))
        return 0


def _pixelforge_machine_id() -> str:
    """Return an app-scoped hash; raw Windows identifiers never leave the machine."""
    source = ""
    if sys.platform == "win32":
        try:
            import winreg

            with winreg.OpenKey(winreg.HKEY_LOCAL_MACHINE, r"SOFTWARE\Microsoft\Cryptography") as key:
                source = str(winreg.QueryValueEx(key, "MachineGuid")[0]).strip()
        except Exception:
            source = ""
    if not source:
        source = f"{platform.node()}|{uuid.getnode()}|{platform.system()}"
    return hashlib.sha256(f"pixelforge-ai-device-v1|{source}".encode("utf-8", errors="ignore")).hexdigest()


class RemoteBillingBackend(KnightAccountClient):
    """Compatibility wrapper: PixelForge talks to the live pixelforge-license API."""

    PLAN_BY_CREDITS = KnightAccountClient.PLAN_BY_CREDITS

    def __init__(self, api_base: str, machine_id: str, app_version: str):
        base = str(api_base or "").strip().rstrip("/")
        # Never send traffic to undeployed /api/knight-account (404 = no checkout / no income).
        if base.endswith("/api/knight-account"):
            base = base[: -len("/api/knight-account")] + "/api/pixelforge-license"
        elif base.endswith("/api/pixelforge-license"):
            pass
        elif "/api/" not in base:
            base = f"{base}/api/pixelforge-license"
        else:
            # Unknown API path — still require HTTPS via parent ctor.
            base = base
        super().__init__(base, machine_id, app_version, product_id="pixelforge")
        self.price_per_credit_cents = 14


@dataclass
class PipelineSettings:
    input_video: Path
    output_video: Path
    model: str
    scale: int
    image_format: str
    threads: str
    start_time: float
    clip_duration: float
    denoise: float
    enable_color: bool
    vibrance: float
    contrast: float
    brightness: float
    saturation: float
    gamma: float
    enable_sharpen: bool
    cas_strength: float
    unsharp1: float
    unsharp2: float
    enable_interpolation: bool
    target_fps: int
    interp_engine: str
    rife_model: str
    apply_final_scale: bool
    preserve_aspect_ratio: bool
    target_width: int
    target_height: int
    crf: int
    encode_preset: str
    video_codec: str
    prefer_hardware_encode: bool
    preserve_media: bool
    chunk_size: int
    resume_job: bool
    include_audio: bool
    keep_intermediate: bool
    auto_deinterlace: bool = True
    nvidia_vsr_mode: str = "auto-standard"
    # Fidelity restore detail strength; negative = the model's tested default.
    restore_detail: float = -1.0
    # Anchor NVIDIA RTX VSR output to the source tone/colour (fidelity head).
    nvidia_fidelity: bool = True


class PipelineRunner:
    def __init__(self, settings: PipelineSettings, log_queue: Queue[str], stop_event: threading.Event):
        self.settings = settings
        self.log_queue = log_queue
        self.stop_event = stop_event
        self.current_process: subprocess.Popen[str] | None = None
        self.total_stages = 6
        self.stage_weight_map: dict[int, float] = {i: 1.0 / self.total_stages for i in range(1, self.total_stages + 1)}
        self.stage_prefix_map: dict[int, float] = {1: 0.0}
        self._last_total_progress: float = 0.0
        self._last_stage_fraction: dict[int, float] = {}
        self._last_emitted_stage_pct: dict[int, float] = {}
        self._upscale_last_scan_ts: float = 0.0
        self._upscale_last_completed: int = 0

    def _configure_stage_weights(
        self,
        frame_count: int,
        work_duration: float,
        source_fps: float,
        post_enabled: bool,
        interpolation_enabled: bool,
    ) -> None:
        # Explicit stage shares make total progress behavior predictable.
        # Stage 2 (Real-ESRGAN) intentionally owns most of the overall progress.
        stage_shares: dict[int, float] = {
            1: 0.10,
            2: 0.52,
            3: 0.10,
            4: 0.14,
            5: 0.10,
            6: 0.04,
        }

        disabled_share = 0.0
        if not post_enabled:
            disabled_share += stage_shares[3]
            stage_shares[3] = 0.0
        if not interpolation_enabled:
            disabled_share += stage_shares[5]
            stage_shares[5] = 0.0

        if disabled_share > 0.0:
            # Redistribute skipped-stage budget toward stages users actually wait on.
            redistribute_targets = [2, 4, 6, 1]
            redistribute_weights = [0.55, 0.25, 0.12, 0.08]
            for target, weight in zip(redistribute_targets, redistribute_weights, strict=False):
                stage_shares[target] += disabled_share * weight

        total_share = sum(stage_shares.values())
        if total_share <= 0:
            self.stage_weight_map = {i: 1.0 / self.total_stages for i in range(1, self.total_stages + 1)}
        else:
            self.stage_weight_map = {stage: (stage_shares.get(stage, 0.0) / total_share) for stage in range(1, self.total_stages + 1)}

        cumulative = 0.0
        self.stage_prefix_map = {}
        for stage_index in range(1, self.total_stages + 1):
            self.stage_prefix_map[stage_index] = cumulative
            cumulative += self.stage_weight_map.get(stage_index, 0.0)

    def log(self, message: str) -> None:
        timestamp = datetime.now().strftime("%H:%M:%S")
        self.log_queue.put(f"[{timestamp}] {message}")

    def _emit_progress(
        self,
        percent: float,
        stage_index: int = 0,
        stage_fraction: float = 0.0,
        stage_name: str = "",
    ) -> None:
        total_pct = max(0.0, min(100.0, percent))
        total_pct = max(self._last_total_progress, total_pct)
        stage_pct = max(0.0, min(100.0, stage_fraction * 100.0))
        last_stage_pct = self._last_emitted_stage_pct.get(int(stage_index), 0.0)
        total_advanced = (total_pct - self._last_total_progress) > 0.02
        stage_advanced = (stage_pct - last_stage_pct) > 0.15
        stage_finished = stage_pct >= 99.99
        if (not total_advanced) and (not stage_advanced) and (not stage_finished):
            return
        self._last_total_progress = total_pct
        self._last_emitted_stage_pct[int(stage_index)] = stage_pct
        safe_name = (stage_name or "").replace("|", "/")
        self.log_queue.put(
            f"[PROGRESS] total={total_pct:.2f}|stage={int(stage_index)}/{self.total_stages}|"
            f"stage_pct={stage_pct:.2f}|stage_name={safe_name}"
        )

    def _set_stage_progress(self, stage_index: int, fraction: float, stage_name: str = "") -> None:
        clamped = max(0.0, min(1.0, fraction))
        previous_fraction = self._last_stage_fraction.get(stage_index, 0.0)
        clamped = max(previous_fraction, clamped)
        self._last_stage_fraction[stage_index] = clamped
        stage_prefix = self.stage_prefix_map.get(stage_index)
        stage_weight = self.stage_weight_map.get(stage_index)
        if stage_prefix is None or stage_weight is None:
            percent = ((stage_index - 1) + clamped) / self.total_stages * 100.0
        else:
            percent = (stage_prefix + (stage_weight * clamped)) * 100.0
        self._emit_progress(percent, stage_index=stage_index, stage_fraction=clamped, stage_name=stage_name)

    @staticmethod
    def _parse_ffmpeg_time_seconds(message: str) -> float | None:
        match = re.search(r"time=(\d+):(\d+):(\d+(?:\.\d+)?)", message)
        if not match:
            return None
        hours = int(match.group(1))
        minutes = int(match.group(2))
        seconds = float(match.group(3))
        return (hours * 3600) + (minutes * 60) + seconds

    @staticmethod
    def _parse_ffmpeg_frame_count(message: str) -> int | None:
        match = re.search(r"frame=\s*(\d+)", message)
        if not match:
            return None
        return int(match.group(1))

    def _update_command_progress(
        self,
        line: str,
        stage_index: int,
        stage_name: str,
        progress_mode: str | None,
        progress_target: float | int | None,
        progress_path: Path | None,
    ) -> None:
        if not progress_mode:
            return

        fraction: float | None = None
        if progress_mode == "frames" and progress_target:
            frame_value = self._parse_ffmpeg_frame_count(line)
            if frame_value is not None:
                fraction = frame_value / float(progress_target)
        elif progress_mode == "time" and progress_target:
            seconds_value = self._parse_ffmpeg_time_seconds(line)
            if seconds_value is not None:
                fraction = seconds_value / float(progress_target)
        elif progress_mode == "upscale":
            # Real-ESRGAN percent output can reset repeatedly; use actual files produced.
            if progress_target and progress_path and progress_path.exists():
                now = time.monotonic()
                if (now - self._upscale_last_scan_ts) >= 0.35:
                    expected_ext = f".{self.settings.image_format.lower()}"
                    completed = sum(
                        1
                        for item in progress_path.iterdir()
                        if item.is_file() and item.suffix.lower() == expected_ext
                    )
                    self._upscale_last_scan_ts = now
                    if completed < self._upscale_last_completed:
                        completed = self._upscale_last_completed
                    else:
                        self._upscale_last_completed = completed
                    fraction = completed / float(progress_target)
                elif self._upscale_last_completed > 0:
                    fraction = self._upscale_last_completed / float(progress_target)
                else:
                    fraction = 0.0
            else:
                # Only use percent text when output frame counting is not available.
                percent_match = re.search(r"(\d+(?:\.\d+)?)%", line)
                if percent_match:
                    fraction = float(percent_match.group(1)) / 100.0

        if fraction is not None:
            self._set_stage_progress(stage_index, fraction, stage_name=stage_name)

    def _run_command(
        self,
        cmd: list[str],
        stage_name: str,
        stage_index: int,
        progress_mode: str | None = None,
        progress_target: float | int | None = None,
        progress_path: Path | None = None,
    ) -> None:
        if self.stop_event.is_set():
            raise RuntimeError("Canceled by user")

        if progress_mode == "upscale":
            self._upscale_last_scan_ts = 0.0
            self._upscale_last_completed = 0

        self._set_stage_progress(stage_index, 0.0, stage_name=stage_name)
        self.log(f"Running {stage_name}...")
        self.log(" ".join(cmd))
        started = datetime.now()

        try:
            self.current_process = subprocess.Popen(
                cmd,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                encoding="utf-8",
                errors="replace",
                creationflags=_NO_WINDOW,
            )
        except FileNotFoundError as exc:
            raise RuntimeError(f"{stage_name} failed because required executable was not found: {exc}") from exc

        assert self.current_process.stdout is not None
        for line in self.current_process.stdout:
            if self.stop_event.is_set():
                self.current_process.terminate()
                raise RuntimeError("Canceled by user")
            clean = line.rstrip()
            if clean:
                self.log(clean)
                self._update_command_progress(clean, stage_index, stage_name, progress_mode, progress_target, progress_path)

        return_code = self.current_process.wait()
        self.current_process = None
        elapsed = (datetime.now() - started).total_seconds()
        self.log(f"{stage_name} completed in {elapsed:.1f}s")
        if return_code != 0:
            raise RuntimeError(f"{stage_name} failed with exit code {return_code}")
        self._set_stage_progress(stage_index, 1.0, stage_name=stage_name)

    @staticmethod
    def _cli_path(path: Path) -> str:
        value = str(path)
        if value.startswith("-"):
            return f".{os.sep}{value}"
        return value

    @staticmethod
    def _ffprobe_value(video_path: Path, field: str) -> str:
        cmd = [
            "ffprobe",
            "-v",
            "error",
            "-select_streams",
            "v:0",
            "-show_entries",
            f"stream={field}",
            "-of",
            "default=noprint_wrappers=1:nokey=1",
            PipelineRunner._cli_path(video_path),
        ]
        out = subprocess.check_output(cmd, text=True, encoding="utf-8", errors="replace", creationflags=_NO_WINDOW)
        return out.strip()

    @staticmethod
    def is_image_output(path: Path) -> bool:
        return path.suffix.lower() in IMAGE_INPUT_SUFFIXES

    def _export_single_frame_output(self, frame_dir: Path, output_path: Path) -> None:
        ext = self.settings.image_format.lower()
        candidates = sorted(frame_dir.glob(f"frame_*.{ext}"))
        if not candidates:
            candidates = sorted(frame_dir.glob("frame_*.*"))
        if not candidates:
            raise FileNotFoundError(f"No processed frames found in {frame_dir}")
        source_frame = candidates[0]
        output_path.parent.mkdir(parents=True, exist_ok=True)
        if source_frame.suffix.lower() == output_path.suffix.lower():
            output_path.write_bytes(source_frame.read_bytes())
            return
        convert_cmd = [
            "ffmpeg",
            "-y",
            "-hide_banner",
            "-loglevel",
            "error",
            "-i",
            str(source_frame),
            str(output_path),
        ]
        self._run_command(convert_cmd, "image export", 6, progress_mode="time", progress_target=0.1)

    @staticmethod
    def is_image_input(path: Path) -> bool:
        return path.suffix.lower() in IMAGE_INPUT_SUFFIXES

    @staticmethod
    def get_video_duration(video_path: Path) -> float:
        if PipelineRunner.is_image_input(video_path):
            return 1.0 / 30.0
        cmd = [
            "ffprobe",
            "-v",
            "error",
            "-show_entries",
            "format=duration",
            "-of",
            "default=noprint_wrappers=1:nokey=1",
            PipelineRunner._cli_path(video_path),
        ]
        out = subprocess.check_output(cmd, text=True, encoding="utf-8", errors="replace", creationflags=_NO_WINDOW)
        text = out.strip()
        if not text or text.upper() == "N/A":
            return 1.0 / 30.0
        return float(text)

    @classmethod
    def get_fps(cls, video_path: Path) -> float:
        if cls.is_image_input(video_path):
            return 30.0
        # Prefer average frame rate for user-facing timing and output duration decisions.
        fps_text = cls._ffprobe_value(video_path, "avg_frame_rate")
        if not fps_text or fps_text == "0/0" or fps_text == "N/A":
            fps_text = cls._ffprobe_value(video_path, "r_frame_rate")
        if "/" in fps_text:
            num, den = fps_text.split("/")
            den_value = float(den) if float(den) != 0 else 1.0
            return float(num) / den_value
        return float(fps_text)

    @classmethod
    def get_frame_count(cls, video_path: Path, duration_override: float | None = None) -> int:
        frames_text = cls._ffprobe_value(video_path, "nb_frames")
        if frames_text and frames_text != "N/A":
            frame_count = int(frames_text)
            if duration_override is None:
                return frame_count

        fps = cls.get_fps(video_path)
        duration = duration_override if duration_override is not None else cls.get_video_duration(video_path)
        return max(1, int(duration * fps))

    def _interlace_plan(self, input_path: Path, media_props) -> dict[str, object]:
        """Decide whether/how to deinterlace (flags + FFmpeg idet), cached per run.

        Explicitly progressive streams are trusted.  Anything flagged interlaced,
        or untagged, is measured with idet: flagged-but-progressive (PsF) material
        is left alone, untagged interlaced material is caught, and the measured
        field order wins over a wrong flag.
        """
        cached = getattr(self, "_interlace_cache", None)
        if cached is not None:
            return cached
        plan: dict[str, object] = {"active": False, "tff": True, "mc": False, "reason": "progressive"}
        if media_props is None or not self.settings.auto_deinterlace or self.is_image_input(input_path):
            self._interlace_cache = plan
            return plan
        order = str(getattr(media_props, "field_order", "") or "").lower()
        if order == "progressive":
            self._interlace_cache = plan
            return plan
        verdict = None
        try:
            probe = subprocess.run(
                ["ffmpeg", "-hide_banner", "-nostats"] + self._trim_input_args()
                + ["-i", str(input_path), "-map", "0:v:0", "-frames:v", "240", "-vf", "idet", "-f", "null", "-"],
                capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=120,
                creationflags=_NO_WINDOW,
            )
            verdict = mc_deinterlace.classify_idet(mc_deinterlace.parse_idet(probe.stderr))
        except Exception:
            verdict = None
        if verdict == "progressive":
            plan["reason"] = f"flagged '{order or 'unknown'}' but idet measured progressive frames"
        elif verdict in {"tff", "bff"}:
            plan.update(active=True, tff=(verdict == "tff"), reason=f"idet measured {verdict.upper()}")
        elif media_props.is_interlaced:
            plan.update(active=True, tff=mc_deinterlace.is_top_field_first(order), reason=f"flagged {order}")
        if plan["active"]:
            plan["mc"] = mc_deinterlace.available()
            if not plan["mc"]:
                plan["reason"] = f"{plan['reason']}; OpenCV unavailable, using BWDIF"
        self._interlace_cache = plan
        return plan

    def _interlace_aware_format(self, pix_fmt: str, extra: str = "") -> str:
        """Pixel-format conversion that treats 4:2:0 chroma per field for MC deinterlacing."""
        plan = getattr(self, "_interlace_cache", None) or {}
        interl = "interl=1:" if plan.get("active") and plan.get("mc") else ""
        options = f"{interl}{extra}".rstrip(":")
        return f"scale={options},format={pix_fmt}" if options else f"format={pix_fmt}"

    def _make_deinterlacer(self):
        plan = getattr(self, "_interlace_cache", None) or {}
        if plan.get("active") and plan.get("mc"):
            return mc_deinterlace.FieldMCDeinterlacer(top_field_first=bool(plan.get("tff", True)))
        return None

    def _build_pre_filter(self, media_props=None) -> str | None:
        filters: list[str] = []
        plan = getattr(self, "_interlace_cache", None)
        if plan is not None:
            if plan.get("active") and not plan.get("mc"):
                parity = "tff" if plan.get("tff", True) else "bff"
                filters.append(f"bwdif=mode=send_frame:parity={parity}:deint=all")
        elif media_props is not None:
            interlace_filter = deinterlace_filter(media_props, self.settings.auto_deinterlace)
            if interlace_filter:
                filters.append(interlace_filter)
        if self.settings.denoise > 0 and not (plan or {}).get("mc"):
            value = f"{self.settings.denoise:.2f}"
            filters.append(f"hqdn3d={value}:{value}")
        if self.settings.enable_color:
            filters.append(
                "vibrance=intensity={v}:rbal=1:gbal=1:bbal=1,eq=contrast={c}:brightness={b}:saturation={s}:gamma={g}".format(
                    v=self.settings.vibrance,
                    c=self.settings.contrast,
                    b=self.settings.brightness,
                    s=self.settings.saturation,
                    g=self.settings.gamma,
                )
            )
        return ",".join(filters) if filters else None

    def _mc_deinterlace_directory(self, frames_dir: Path, deinterlacer) -> None:
        """Rewrite extracted frames in place with motion-compensated field reconstruction."""
        if not PIL_AVAILABLE:
            return
        import numpy as _np

        frames = sorted(item for item in frames_dir.iterdir() if item.is_file()
                        and item.suffix.lower() in {".png", ".jpg", ".jpeg"})
        self.log(f"[INFO] Motion-compensated field reconstruction on {len(frames):,} extracted frames")
        for index, path in enumerate(frames, start=1):
            if self.stop_event.is_set():
                raise RuntimeError("Canceled by user")
            with Image.open(path) as image:
                rgb = _np.asarray(image.convert("RGB"), dtype=_np.uint8)
            fixed = deinterlacer.process(rgb.transpose(2, 0, 1)[[1, 0, 2]])[[1, 0, 2]].transpose(1, 2, 0)
            result = Image.fromarray(_np.ascontiguousarray(fixed), mode="RGB")
            if path.suffix.lower() == ".png":
                result.save(path, format="PNG", compress_level=1)
            else:
                result.save(path, format="JPEG", quality=95, subsampling=0)
            if index % 10 == 0 or index == len(frames):
                self._set_stage_progress(1, index / max(1, len(frames)), stage_name="field reconstruction")

    def _build_post_filter(self) -> str | None:
        filters: list[str] = []
        if self.settings.enable_sharpen:
            filters.append(f"cas={self.settings.cas_strength}")
            filters.append(f"unsharp=5:5:{self.settings.unsharp1}:5:5:0.0")
            filters.append(f"unsharp=7:7:{self.settings.unsharp2}:7:7:0.0")
        if self.settings.apply_final_scale:
            w = self.settings.target_width
            h = self.settings.target_height
            if self.settings.preserve_aspect_ratio:
                filters.append(
                    f"scale={w}:{h}:force_original_aspect_ratio=decrease:flags=lanczos,"
                    f"pad={w}:{h}:(ow-iw)/2:(oh-ih)/2:color=black"
                )
            else:
                filters.append(f"scale={w}:{h}:flags=lanczos")
        return ",".join(filters) if filters else None

    def _trim_input_args(self) -> list[str]:
        args: list[str] = []
        if self.settings.start_time > 0:
            args.extend(["-ss", str(self.settings.start_time)])
        if self.settings.clip_duration > 0:
            args.extend(["-t", str(self.settings.clip_duration)])
        return args

    def _upscale_onnx_directory(
        self,
        model_key: str,
        frames_in: Path,
        frames_out: Path,
        expected_frames: int,
    ) -> None:
        """Run a modern ONNX model once per frame with one shared DirectML session."""
        if not PIL_AVAILABLE:
            raise RuntimeError("Pillow is required for the DirectML upscale engines")
        restore = RESTORE_CATALOG.get(model_key)
        model = restore or ONNX_MODEL_CATALOG.get(model_key)
        if model is None:
            raise ValueError(f"Unknown ONNX model: {model_key}")
        model_path = _ONNX_MODELS_DIR / model.filename
        if restore is not None:
            restore_runner = RestoreUpscaler(model_path, restore.scale, tile_size=restore.tile_size, context=restore.context)
            restore_detail = float(self.settings.restore_detail if self.settings.restore_detail >= 0 else restore.detail)

            class _RestoreFrames:
                provider = restore_runner.provider

                @staticmethod
                def upscale_image(image, cancel_event=None):
                    return restore_runner.upscale_image(
                        image, detail=restore_detail, chroma_mix=restore.chroma_mix, cancel_event=cancel_event
                    )

            runner = _RestoreFrames()
        else:
            runner = OnnxUpscaler(model_path, model.scale, tile_size=256, context=16)
        self.log(f"[INFO] ONNX provider: {runner.provider}")
        candidates = sorted(
            item for item in frames_in.iterdir()
            if item.is_file() and item.suffix.lower() in {".png", ".jpg", ".jpeg", ".webp"}
        )
        total = max(1, len(candidates) or int(expected_frames))
        frames_out.mkdir(parents=True, exist_ok=True)
        self._set_stage_progress(2, 0.0, stage_name="DirectML AI upscale")
        for index, source_path in enumerate(candidates, start=1):
            if self.stop_event.is_set():
                raise RuntimeError("Canceled by user")
            destination = frames_out / source_path.name
            if destination.is_file() and destination.stat().st_size > 0:
                if not self.settings.keep_intermediate:
                    source_path.unlink(missing_ok=True)
                self._set_stage_progress(2, index / total, stage_name="DirectML AI upscale (resumed)")
                continue
            with Image.open(source_path) as source:
                enhanced = runner.upscale_image(source, cancel_event=self.stop_event)
            if self.settings.image_format == "jpg":
                enhanced.save(destination, format="JPEG", quality=95, subsampling=0)
            else:
                enhanced.save(destination, format="PNG", compress_level=1)
            if not self.settings.keep_intermediate:
                source_path.unlink(missing_ok=True)
            self._set_stage_progress(2, index / total, stage_name="DirectML AI upscale")
        if not candidates:
            completed = sum(1 for item in frames_out.iterdir() if item.is_file())
            if completed < expected_frames:
                raise FileNotFoundError(f"No decoded frames found in {frames_in}")
            self._set_stage_progress(2, 1.0, stage_name="DirectML AI upscale (resumed)")
        completed = sum(1 for item in frames_out.iterdir() if item.is_file())
        if completed < expected_frames:
            raise RuntimeError(f"DirectML upscale produced {completed:,} of {expected_frames:,} expected frames")

    @staticmethod
    def _read_exact(stream, byte_count: int) -> bytes:
        """Read one raw-video frame even when a pipe returns partial chunks."""
        chunks: list[bytes] = []
        remaining = int(byte_count)
        while remaining > 0:
            chunk = stream.read(remaining)
            if not chunk:
                break
            chunks.append(chunk)
            remaining -= len(chunk)
        return b"".join(chunks)

    def _resolve_nvidia_worker(self) -> NvidiaWorker:
        worker = discover_nvidia_worker(_APP_DIR, _PERSISTENT_DATA_DIR)
        if worker is None:
            raise FileNotFoundError(
                "The optional NVIDIA RTX engine pack is not installed. Use Install RTX in PixelForge, "
                "then retry. The standard DirectML/Vulkan profiles remain available."
            )
        return worker

    def _nvidia_native_output_dimensions(self, width: int, height: int) -> tuple[int, int]:
        """Use the requested deliverable directly, bounded by NVIDIA VSR's 4x limit."""
        source_w = max(1, int(width))
        source_h = max(1, int(height))
        if self.settings.apply_final_scale:
            desired_w = max(1, int(self.settings.target_width))
            desired_h = max(1, int(self.settings.target_height))
        else:
            desired_w = source_w * 4
            desired_h = source_h * 4
        # VSR does not downscale. Same-resolution modes enhance/restore; FFmpeg
        # performs any requested downscale in the one final encode.
        output_w = max(source_w, min(desired_w, source_w * 4))
        output_h = max(source_h, min(desired_h, source_h * 4))
        return output_w, output_h

    def _nvidia_quality_for_dimensions(self, width: int, height: int, output_width: int, output_height: int) -> str:
        mode = str(self.settings.nvidia_vsr_mode or "auto-standard")
        same_resolution = int(width) == int(output_width) and int(height) == int(output_height)
        if same_resolution:
            return {
                "auto-clean": "deblur-low",
                "auto-restore": "denoise-high",
                "auto-standard": "deblur-medium",
            }.get(mode, mode if mode.startswith(("denoise-", "deblur-")) else "deblur-medium")
        return {
            "auto-clean": "clean-ultra",
            "auto-restore": "ultra",
            "auto-standard": "ultra",
        }.get(mode, mode if not mode.startswith(("denoise-", "deblur-")) else "ultra")

    def _detect_vram_mb(self) -> int:
        cached = getattr(self, "_cached_vram_mb", None)
        if cached is not None:
            return int(cached)
        try:
            hw = detect_nvidia_hardware()
            vram = int(hw.vram_mb or 0)
        except Exception:
            vram = 0
        self._cached_vram_mb = vram
        return vram

    def _start_nvidia_worker(
        self,
        width: int,
        height: int,
        output_width: int,
        output_height: int,
        *,
        stderr,
        fuse_head: Path | None = None,
        matrix: str = "bt709",
        detail: float = 1.0,
        chroma_mix: float = 0.5,
    ) -> subprocess.Popen[bytes]:
        worker = self._resolve_nvidia_worker()
        quality = self._nvidia_quality_for_dimensions(width, height, output_width, output_height)
        command = nvidia_worker_command(
            worker,
            build_vsr_worker_args(
                width,
                height,
                output_width,
                output_height,
                quality,
                fuse_head=fuse_head,
                matrix=matrix,
                detail=detail,
                chroma_mix=chroma_mix,
            ),
        )
        environment = os.environ.copy()
        environment.setdefault("PIXELFORGE_NVIDIA_CACHE", str(_PERSISTENT_DATA_DIR / "nvidia-cache"))
        fusion_note = f" + in-worker fusion ({fuse_head.name})" if fuse_head is not None else ""
        self.log(
            f"[INFO] NVIDIA RTX worker: {worker.source} | mode={quality}{fusion_note} | "
            f"{width}x{height} -> {output_width}x{output_height}"
        )
        return subprocess.Popen(
            command,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=stderr,
            env=environment,
            creationflags=_NO_WINDOW,
            bufsize=STREAM_PIPE_BUFSIZE,
        )

    def _start_cuda_restore_worker(
        self,
        *,
        worker: NvidiaWorker,
        model_path: Path,
        width: int,
        height: int,
        scale: int,
        matrix: str,
        detail: float,
        chroma_mix: float,
        tile_size: int,
        context: int,
        high_bit: bool,
        stderr,
    ) -> subprocess.Popen[bytes]:
        command = nvidia_worker_command(
            worker,
            build_restore_worker_args(
                model_path,
                width,
                height,
                scale=scale,
                matrix=matrix,
                detail=detail,
                chroma_mix=chroma_mix,
                tile_size=tile_size,
                context=context,
                high_bit=high_bit,
            ),
        )
        environment = os.environ.copy()
        environment.setdefault("PIXELFORGE_NVIDIA_CACHE", str(_PERSISTENT_DATA_DIR / "nvidia-cache"))
        self.log(
            f"[INFO] CUDA restore worker: {worker.source} | tile={tile_size} context={context} | "
            f"{width}x{height} -> {width * scale}x{height * scale}"
        )
        return subprocess.Popen(
            command,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=stderr,
            env=environment,
            creationflags=_NO_WINDOW,
            bufsize=STREAM_PIPE_BUFSIZE,
        )

    def _upscale_nvidia_directory(
        self,
        frames_in: Path,
        frames_out: Path,
        expected_frames: int,
    ) -> None:
        if not PIL_AVAILABLE:
            raise RuntimeError("Pillow is required for NVIDIA RTX image/frame processing")
        candidates = sorted(
            item for item in frames_in.iterdir()
            if item.is_file() and item.suffix.lower() in {".png", ".jpg", ".jpeg", ".webp"}
        )
        if not candidates:
            completed = sum(1 for item in frames_out.iterdir() if item.is_file())
            if completed >= expected_frames:
                self._set_stage_progress(2, 1.0, stage_name="NVIDIA RTX VSR (resumed)")
                return
            raise FileNotFoundError(f"No decoded frames found in {frames_in}")
        with Image.open(candidates[0]) as first:
            width, height = first.size
        output_width, output_height = self._nvidia_native_output_dimensions(width, height)
        input_bytes = width * height * 3
        output_bytes = output_width * output_height * 3
        frames_out.mkdir(parents=True, exist_ok=True)
        worker_log = tempfile.TemporaryFile(mode="w+b")
        worker_process = self._start_nvidia_worker(
            width, height, output_width, output_height, stderr=worker_log
        )
        try:
            if worker_process.stdin is None or worker_process.stdout is None:
                raise RuntimeError("Unable to open NVIDIA RTX worker pipes")
            total = max(1, len(candidates) or int(expected_frames))
            for index, source_path in enumerate(candidates, start=1):
                if self.stop_event.is_set():
                    raise RuntimeError("Canceled by user")
                destination = frames_out / source_path.name
                if destination.is_file() and destination.stat().st_size > 0:
                    if not self.settings.keep_intermediate:
                        source_path.unlink(missing_ok=True)
                    self._set_stage_progress(2, index / total, stage_name="NVIDIA RTX VSR (resumed)")
                    continue
                with Image.open(source_path) as source:
                    rgb = source.convert("RGB")
                    if rgb.size != (width, height):
                        raise RuntimeError("NVIDIA frame sequence changed dimensions unexpectedly")
                    payload = rgb.tobytes()
                if len(payload) != input_bytes:
                    raise RuntimeError("NVIDIA input frame has an unexpected byte size")
                worker_process.stdin.write(payload)
                worker_process.stdin.flush()
                restored = self._read_exact(worker_process.stdout, output_bytes)
                if len(restored) != output_bytes:
                    worker_log.seek(0)
                    details = worker_log.read().decode("utf-8", errors="replace")[-4000:]
                    raise RuntimeError(f"NVIDIA RTX worker returned a partial frame.\n{details}")
                enhanced = Image.frombytes("RGB", (output_width, output_height), restored)
                if self.settings.image_format == "jpg":
                    enhanced.save(destination, format="JPEG", quality=95, subsampling=0)
                else:
                    enhanced.save(destination, format="PNG", compress_level=1)
                if not self.settings.keep_intermediate:
                    source_path.unlink(missing_ok=True)
                self._set_stage_progress(2, index / total, stage_name="NVIDIA RTX Video Super Resolution")
            worker_process.stdin.close()
            worker_code = worker_process.wait(timeout=30)
            if worker_code != 0:
                worker_log.seek(0)
                details = worker_log.read().decode("utf-8", errors="replace")[-4000:]
                raise RuntimeError(f"NVIDIA RTX worker failed with exit code {worker_code}.\n{details}")
        finally:
            if worker_process.poll() is None:
                worker_process.terminate()
            worker_log.close()
        completed = sum(1 for item in frames_out.iterdir() if item.is_file())
        if completed < expected_frames:
            raise RuntimeError(f"NVIDIA RTX VSR produced {completed:,} of {expected_frames:,} expected frames")

    def _run_onnx_streaming_video(
        self,
        *,
        model_key: str,
        input_path: Path,
        output_path: Path,
        media_props,
        source_fps: float,
        frame_count: int,
        work_duration: float,
        pre_filter: str | None,
        post_filter: str | None,
        interpolation_enabled: bool,
    ) -> None:
        """Decode -> AI worker -> final encoder with bounded 3-stage streaming."""
        uses_nvidia = model_key == NVIDIA_MODEL_KEY
        model = None if uses_nvidia else ONNX_MODEL_CATALOG[model_key]
        vram_mb = self._detect_vram_mb()
        runner = None
        if not uses_nvidia:
            tile_override = str(os.environ.get("PIXELFORGE_TILE_SIZE", "")).strip()
            tile_size = (
                int(tile_override)
                if tile_override.isdigit()
                else select_optimal_tile_size(vram_mb, model.scale, "DmlExecutionProvider", default_tile=256)
            )
            runner = OnnxUpscaler(
                _ONNX_MODELS_DIR / model.filename, model.scale, tile_size=tile_size, context=16
            )
            self.log(f"[INFO] ONNX provider: {runner.provider} | tile={runner.tile_size}")

        high_precision = bool(media_props.is_hdr or media_props.is_high_bit_depth)
        if uses_nvidia and high_precision:
            raise RuntimeError(
                "NVIDIA RTX VSR currently accepts 8-bit SDR frames. Keep the precision guard enabled so "
                "HDR/10-bit media uses the FP32 DirectML profile."
            )
        raw_pix_fmt = "rgb48le" if high_precision else "rgb24"
        sample_dtype = None if runner is None else (runner.np.dtype("<u2") if high_precision else runner.np.uint8)
        # NVIDIA RTX VSR + fidelity head: decode Y'CbCr, fuse inside CUDA worker when
        # available (avoiding DirectML round-trip in the parent process), else parent FusionHead.
        fusion_head = None
        in_worker_fusion_head: Path | None = None
        fusion_matrix = fidelity_matrix_for(media_props.color_space)
        if uses_nvidia and self.settings.nvidia_fidelity and not high_precision:
            nv_w, nv_h = self._nvidia_native_output_dimensions(int(media_props.width), int(media_props.height))
            head_name = nvidia_fusion_head_file(int(media_props.width), int(media_props.height), nv_w, nv_h)
            if head_name:
                head_path = _ONNX_MODELS_DIR / head_name
                worker_candidate = discover_nvidia_worker(_APP_DIR, _PERSISTENT_DATA_DIR)
                if (
                    head_path.is_file()
                    and os.environ.get("PIXELFORGE_DISABLE_CUDA_RESTORE", "").strip() != "1"
                    and nvidia_worker_supports_cuda_restore(worker_candidate)
                ):
                    in_worker_fusion_head = head_path
                    self.log(f"[INFO] RTX fidelity head fused in-worker on CUDA (matrix={fusion_matrix}).")
                else:
                    try:
                        fusion_head = FusionHead(head_path)
                        self.log(f"[INFO] RTX fidelity head active ({fusion_head.provider}, matrix={fusion_matrix}).")
                    except Exception as exc:  # pragma: no cover - optional quality stage
                        self.log(f"[WARN] RTX fidelity head unavailable ({exc}); using plain RTX output.")
                        fusion_head = None
        uses_fusion = in_worker_fusion_head is not None or fusion_head is not None
        decode_pix_fmt = "yuv444p" if uses_fusion else raw_pix_fmt
        encode_pix_fmt = "yuv444p16le" if uses_fusion else raw_pix_fmt
        bytes_per_sample = 2 if high_precision else 1
        input_width = int(media_props.width)
        input_height = int(media_props.height)
        if uses_nvidia:
            output_width, output_height = self._nvidia_native_output_dimensions(input_width, input_height)
        else:
            output_width = input_width * model.scale
            output_height = input_height * model.scale
        input_frame_bytes = input_width * input_height * 3 * bytes_per_sample
        output_frame_bytes = (
            output_width * output_height * 3 * (2 if in_worker_fusion_head is not None else bytes_per_sample)
        )

        if high_precision:
            self.log(
                "[INFO] High-bit DirectML path active: FFmpeg rgb48le -> FP32 ONNX inference -> "
                "rgb48le final encoder input (no 8-bit frame quantization)."
            )
            if media_props.is_hdr:
                self.log(
                    "[WARN] HDR transfer/color metadata is preserved, but the selected SPAN model was not "
                    "trained specifically for scene-linear HDR imagery."
                )
        elif uses_nvidia:
            self.log("[INFO] SDR NVIDIA RTX VSR streaming path active: no decoded or enhanced frame directories.")
        else:
            self.log("[INFO] SDR DirectML streaming path active: no decoded or enhanced frame directories.")

        hwaccel_args = video_decode_hwaccel_args(
            media_props,
            available_ffmpeg_hwaccels(),
            prefer_hardware=self.settings.prefer_hardware_encode,
        )
        decode_command = ["ffmpeg", "-hide_banner", "-loglevel", "error"]
        decode_command += hwaccel_args
        decode_command += self._trim_input_args()
        decode_command += ["-i", str(input_path), "-map", "0:v:0", "-vsync", "0"]
        deinterlacer = self._make_deinterlacer()
        if uses_fusion:
            decode_command += ["-vf", ",".join(
                [f for f in [pre_filter, self._interlace_aware_format("yuv444p", "out_range=tv")] if f]
            )]
        elif pre_filter or deinterlacer is not None:
            decode_command += ["-vf", ",".join(
                [f for f in [pre_filter, self._interlace_aware_format(decode_pix_fmt) if deinterlacer else None] if f]
            )]
        decode_command += ["-f", "rawvideo", "-pix_fmt", decode_pix_fmt, "pipe:1"]

        suffix = output_path.suffix.lower()
        if suffix not in {".mp4", ".mkv", ".mov"}:
            raise ValueError("Streaming video output must use .mp4, .mkv, or .mov.")
        if self.settings.video_codec == "ProRes 422 HQ" and suffix != ".mov":
            raise ValueError("ProRes 422 HQ requires a .mov output file.")

        encode_args, encoder_label = video_encode_args(
            self.settings.video_codec,
            prefer_hardware=self.settings.prefer_hardware_encode,
            crf=self.settings.crf,
            encode_preset=self.settings.encode_preset,
            source=media_props,
            encoders=available_ffmpeg_encoders(),
        )
        encode_filters = [value for value in [post_filter] if value]
        final_fps = float(source_fps)
        if interpolation_enabled:
            encode_filters.append(
                f"minterpolate=fps={self.settings.target_fps}:mi_mode=mci:mc_mode=aobmc:"
                "me_mode=bidir:vsbmc=1:scd=fdiff:scd_threshold=10"
            )
            final_fps = float(self.settings.target_fps)

        encode_command = [
            "ffmpeg", "-y", "-hide_banner", "-loglevel", "error",
            "-f", "rawvideo", "-pixel_format", encode_pix_fmt,
        ]
        if uses_fusion:
            encode_command += ["-color_range", "tv"]
        encode_command += [
            "-video_size", f"{output_width}x{output_height}",
            "-framerate", f"{source_fps:.8f}", "-i", "pipe:0",
        ]
        encode_command += self._trim_input_args()
        encode_command += ["-i", str(input_path), "-map", "0:v:0"]
        if self.settings.include_audio:
            encode_command += ["-map", "1:a?"] if self.settings.preserve_media else ["-map", "1:a:0?"]
        if self.settings.preserve_media:
            encode_command += ["-map", "1:s?", "-map_metadata", "1", "-map_chapters", "1"]
            if suffix == ".mkv":
                encode_command += ["-map", "1:t?"]
        encode_command += encode_args
        if encode_filters:
            encode_command += ["-vf", ",".join(encode_filters)]
        encode_command += color_metadata_args(media_props)
        if self.settings.include_audio:
            encode_command += ["-c:a", "copy"]
        if self.settings.preserve_media and media_props.subtitle_streams:
            encode_command += ["-c:s", "mov_text" if suffix in {".mp4", ".mov"} else "copy"]
        if self.settings.preserve_media and suffix == ".mkv" and media_props.attachment_streams:
            encode_command += ["-c:t", "copy"]
        encode_command += ["-t", f"{work_duration:.6f}", "-max_muxing_queue_size", "4096"]
        if suffix in {".mp4", ".mov"}:
            encode_command += ["-movflags", "+faststart"]
        encode_command.append(str(output_path))

        self.log("[1/6] Streaming source frames (bounded memory)")
        self.log("[2/6] NVIDIA RTX Video Super Resolution" if uses_nvidia else "[2/6] DirectML AI upscale")
        self.log("[3/6] Post-processing in final FFmpeg graph" if post_filter else "[3/6] Post-processing skipped")
        self.log("[4/6] No intermediate video or frame checkpoint encode")
        self.log("[5/6] FFmpeg minterpolate in final graph" if interpolation_enabled else "[5/6] Interpolation skipped")
        self.log(f"[6/6] Single final encode and media mux — {encoder_label}")

        decoded_log = tempfile.TemporaryFile(mode="w+b")
        encoded_log = tempfile.TemporaryFile(mode="w+b")
        decoder = None
        encoder = None
        ai_worker = None
        ai_worker_log = tempfile.TemporaryFile(mode="w+b") if uses_nvidia else None
        processed = 0
        try:
            encoder = subprocess.Popen(
                encode_command,
                stdin=subprocess.PIPE,
                stdout=subprocess.DEVNULL,
                stderr=encoded_log,
                creationflags=_NO_WINDOW,
                bufsize=STREAM_PIPE_BUFSIZE,
            )
            self.current_process = encoder
            if uses_nvidia:
                ai_worker = self._start_nvidia_worker(
                    input_width,
                    input_height,
                    output_width,
                    output_height,
                    stderr=ai_worker_log,
                    fuse_head=in_worker_fusion_head,
                    matrix=fusion_matrix,
                    detail=NVIDIA_FUSION_DETAIL,
                    chroma_mix=NVIDIA_FUSION_CHROMA_MIX,
                )
            decoder = subprocess.Popen(
                decode_command,
                stdout=subprocess.PIPE,
                stderr=decoded_log,
                creationflags=_NO_WINDOW,
                bufsize=STREAM_PIPE_BUFSIZE,
            )
            if decoder.stdout is None or encoder.stdin is None:
                raise RuntimeError("Unable to open the AI streaming pipes")
            if uses_nvidia and (ai_worker is None or ai_worker.stdin is None or ai_worker.stdout is None):
                raise RuntimeError("Unable to open the NVIDIA RTX worker pipes")

            def _terminate_all() -> None:
                for proc in (decoder, ai_worker, encoder):
                    if proc is not None and proc.poll() is None:
                        try:
                            proc.terminate()
                        except Exception:
                            pass

            def _decode_one():
                raw_frame = self._read_exact(decoder.stdout, input_frame_bytes)
                if not raw_frame:
                    return None
                if len(raw_frame) != input_frame_bytes:
                    raise RuntimeError(
                        f"FFmpeg returned a partial raw frame ({len(raw_frame):,} of {input_frame_bytes:,} bytes)"
                    )
                if uses_nvidia:
                    if in_worker_fusion_head is not None:
                        if deinterlacer is not None:
                            import numpy as _np

                            planes = _np.frombuffer(raw_frame, dtype=_np.uint8).reshape(3, input_height, input_width)
                            raw_frame = deinterlacer.process(planes).tobytes(order="C")
                        return (raw_frame, None)
                    if fusion_head is not None:
                        import numpy as _np

                        planes = _np.frombuffer(raw_frame, dtype=_np.uint8).reshape(3, input_height, input_width)
                        if deinterlacer is not None:
                            planes = deinterlacer.process(planes)
                        rgb = fidelity_yuv_to_rgb(planes[0], planes[1], planes[2], matrix=fusion_matrix, peak=255.0)
                        rgb_bytes = _np.clip(_np.rint(rgb * 255.0), 0, 255).astype(_np.uint8).tobytes(order="C")
                        return (rgb_bytes, planes)
                    if deinterlacer is not None:
                        import numpy as _np

                        packed = _np.frombuffer(raw_frame, dtype=_np.uint8).reshape(input_height, input_width, 3)
                        fixed = deinterlacer.process(packed.transpose(2, 0, 1)[[1, 0, 2]])
                        raw_frame = fixed[[1, 0, 2]].transpose(1, 2, 0).astype(_np.uint8).tobytes(order="C")
                    return (raw_frame, None)
                source = runner.np.frombuffer(raw_frame, dtype=sample_dtype).reshape(input_height, input_width, 3)
                if deinterlacer is not None:
                    fixed = deinterlacer.process(source.transpose(2, 0, 1)[[1, 0, 2]])
                    source = fixed[[1, 0, 2]].transpose(1, 2, 0).astype(sample_dtype)
                return source

            def _infer_one(item) -> bytes:
                if uses_nvidia:
                    worker_input, planes = item
                    ai_worker.stdin.write(worker_input)
                    ai_worker.stdin.flush()
                    payload = self._read_exact(ai_worker.stdout, output_frame_bytes)
                    if len(payload) != output_frame_bytes:
                        ai_worker_log.seek(0)
                        details = ai_worker_log.read().decode("utf-8", errors="replace")[-4000:]
                        raise RuntimeError(f"NVIDIA RTX worker returned a partial frame.\n{details}")
                    if fusion_head is not None:
                        import numpy as _np

                        ai_rgb = _np.frombuffer(payload, dtype=_np.uint8).reshape(output_height, output_width, 3)
                        payload = fusion_head.fuse(
                            ai_rgb, planes, matrix=fusion_matrix,
                            detail=NVIDIA_FUSION_DETAIL, chroma_mix=NVIDIA_FUSION_CHROMA_MIX,
                        ).astype("<u2", copy=False).tobytes(order="C")
                    return payload
                enhanced = runner.upscale_array(item, cancel_event=self.stop_event)
                if high_precision:
                    return enhanced.astype("<u2", copy=False).tobytes(order="C")
                return enhanced.tobytes(order="C")

            def _encode_one(payload: bytes) -> None:
                encoder.stdin.write(payload)

            def _on_done(count: int) -> None:
                fraction = min(0.99, count / max(1, frame_count))
                self._set_stage_progress(1, fraction, stage_name="stream decode")
                self._set_stage_progress(
                    2,
                    fraction,
                    stage_name="NVIDIA RTX VSR" if uses_nvidia else "DirectML AI upscale",
                )
                self._set_stage_progress(6, fraction, stage_name="single final encode")

            processed = run_streaming_pipeline(
                decode_frame=_decode_one,
                infer_frame=_infer_one,
                encode_frame=_encode_one,
                stop_event=self.stop_event,
                queue_size=3,
                on_frame_done=_on_done,
                on_abort=_terminate_all,
            )

            decoder.stdout.close()
            decoder_code = decoder.wait()
            if ai_worker is not None:
                ai_worker.stdin.close()
                ai_worker_code = ai_worker.wait(timeout=30)
                if ai_worker_code != 0:
                    ai_worker_log.seek(0)
                    details = ai_worker_log.read().decode("utf-8", errors="replace")[-4000:]
                    raise RuntimeError(f"NVIDIA RTX worker failed with exit code {ai_worker_code}.\n{details}")
            encoder.stdin.close()
            encoder_code = encoder.wait()
            self.current_process = None
            if decoder_code != 0 or encoder_code != 0:
                decoded_log.seek(0)
                encoded_log.seek(0)
                details = (decoded_log.read() + b"\n" + encoded_log.read()).decode("utf-8", errors="replace")[-6000:]
                raise RuntimeError(
                    f"Streaming pipeline failed (decoder={decoder_code}, encoder={encoder_code}).\n{details}"
                )
        except Exception:
            for process in (decoder, ai_worker, encoder):
                if process is not None and process.poll() is None:
                    process.terminate()
            raise
        finally:
            self.current_process = None
            decoded_log.close()
            encoded_log.close()
            if ai_worker_log is not None:
                ai_worker_log.close()

        if processed < 1 or not output_path.is_file():
            raise RuntimeError("Streaming pipeline produced no output frames")
        output_duration = self.get_video_duration(output_path)
        duration_drift = output_duration - work_duration
        output_frame_count = self.get_frame_count(output_path)
        self.log(
            f"Integrity check: expected {work_duration:.3f}s, output {output_duration:.3f}s, "
            f"drift {duration_drift:+.3f}s."
        )
        self.log(
            f"Frame summary: streamed {processed:,}, output {output_frame_count:,}, "
            f"output FPS {self.get_fps(output_path):.3f} (target {final_fps:.3f})"
        )
        self.log(
            f"Media preserved: audio={media_props.audio_streams if self.settings.include_audio else 0}, "
            f"subtitles={media_props.subtitle_streams if self.settings.preserve_media else 0}, "
            f"chapters={media_props.chapters if self.settings.preserve_media else 0}."
        )
        self._set_stage_progress(1, 1.0, stage_name="stream decode complete")
        self._set_stage_progress(2, 1.0, stage_name="NVIDIA RTX VSR complete" if uses_nvidia else "DirectML upscale complete")
        self._set_stage_progress(3, 1.0, stage_name="post-processing complete")
        self._set_stage_progress(4, 1.0, stage_name="frame stream complete")
        self._set_stage_progress(5, 1.0, stage_name="interpolation complete")
        self._emit_progress(100.0, stage_index=6, stage_fraction=1.0, stage_name="finalizing output")
        self.log("=" * 78)
        self.log("Completed successfully")
        self.log(f"Output: {output_path}")
        self.log(f"Output size: {output_path.stat().st_size / 1024**2:.2f} MB")
        self.log("=" * 78)

    def _run_restore_streaming_video(
        self,
        *,
        model_key: str,
        input_path: Path,
        output_path: Path,
        media_props,
        source_fps: float,
        frame_count: int,
        work_duration: float,
        pre_filter: str | None,
        post_filter: str | None,
        interpolation_enabled: bool,
    ) -> None:
        """Decode Y'CbCr -> fidelity-fused restore graph -> single final encode.

        Unlike the RGB path, frames never round-trip through an FFmpeg RGB
        conversion: the source's own luma/chroma low frequencies are carried to
        the output, so tone, super-whites/blacks and colour cannot drift, and the
        network only contributes texture and edges.
        """
        import numpy as _np

        model = RESTORE_CATALOG[model_key]
        model_path = _ONNX_MODELS_DIR / model.filename
        matrix = fidelity_matrix_for(media_props.color_space)
        detail = float(self.settings.restore_detail if self.settings.restore_detail >= 0 else model.detail)
        high_precision = bool(media_props.is_hdr or media_props.is_high_bit_depth)
        decode_pix_fmt = "yuv444p16le" if high_precision else "yuv444p"
        sample_dtype = _np.dtype("<u2") if high_precision else _np.uint8
        bytes_per_sample = 2 if high_precision else 1
        input_width = int(media_props.width)
        input_height = int(media_props.height)
        output_width = input_width * model.scale
        output_height = input_height * model.scale
        input_frame_bytes = input_width * input_height * 3 * bytes_per_sample
        output_frame_bytes = output_width * output_height * 3 * 2

        vram_mb = self._detect_vram_mb()
        worker_candidate = discover_nvidia_worker(_APP_DIR, _PERSISTENT_DATA_DIR)
        prefer_cuda_worker = (
            os.environ.get("PIXELFORGE_DISABLE_CUDA_RESTORE", "").strip() != "1"
            and nvidia_worker_supports_cuda_restore(worker_candidate)
        )
        tile_override = str(os.environ.get("PIXELFORGE_TILE_SIZE", "")).strip()
        tile_size = (
            int(tile_override)
            if tile_override.isdigit()
            else select_optimal_tile_size(
                vram_mb,
                model.scale,
                "CUDAExecutionProvider" if prefer_cuda_worker else "DmlExecutionProvider",
                default_tile=model.tile_size,
            )
        )

        runner: RestoreUpscaler | None = None
        cuda_worker: subprocess.Popen[bytes] | None = None
        cuda_worker_log = tempfile.TemporaryFile(mode="w+b") if prefer_cuda_worker else None
        if prefer_cuda_worker and worker_candidate is not None:
            try:
                cuda_worker = self._start_cuda_restore_worker(
                    worker=worker_candidate,
                    model_path=model_path,
                    width=input_width,
                    height=input_height,
                    scale=model.scale,
                    matrix=matrix,
                    detail=detail,
                    chroma_mix=model.chroma_mix,
                    tile_size=tile_size,
                    context=model.context,
                    high_bit=high_precision,
                    stderr=cuda_worker_log,
                )
            except Exception as exc:
                self.log(f"[WARN] CUDA restore worker failed to start ({exc}); falling back to DirectML.")
                cuda_worker = None

        if cuda_worker is None:
            runner = RestoreUpscaler(model_path, model.scale, tile_size=tile_size, context=model.context)
            self.log(f"[INFO] ONNX provider: {runner.provider} | tile={runner.tile_size}")
        self.log(
            f"[INFO] Fidelity restore: {model.label} | detail={detail:.2f} chroma_mix={model.chroma_mix:.2f} "
            f"matrix={matrix} (Y'CbCr path, no RGB round trip)"
        )
        if high_precision:
            self.log("[INFO] High-bit restore path: 16-bit Y'CbCr in, FP32 inference, 16-bit Y'CbCr to the encoder.")

        # Always hand the network limited-range samples; full-range (JPEG/phone)
        # sources are converted once here and tagged as limited on output.
        decode_filters = [value for value in [pre_filter] if value]
        decode_filters.append(self._interlace_aware_format(decode_pix_fmt, "out_range=tv"))
        deinterlacer = self._make_deinterlacer()
        if deinterlacer is not None:
            self.log("[INFO] Motion-compensated field reconstruction runs before the restore network.")
        hwaccel_args = video_decode_hwaccel_args(
            media_props,
            available_ffmpeg_hwaccels(),
            prefer_hardware=self.settings.prefer_hardware_encode,
        )
        decode_command = ["ffmpeg", "-hide_banner", "-loglevel", "error"]
        decode_command += hwaccel_args
        decode_command += self._trim_input_args()
        decode_command += ["-i", str(input_path), "-map", "0:v:0", "-vsync", "0", "-vf", ",".join(decode_filters)]
        decode_command += ["-f", "rawvideo", "-pix_fmt", decode_pix_fmt, "pipe:1"]

        suffix = output_path.suffix.lower()
        if suffix not in {".mp4", ".mkv", ".mov"}:
            raise ValueError("Streaming video output must use .mp4, .mkv, or .mov.")
        if self.settings.video_codec == "ProRes 422 HQ" and suffix != ".mov":
            raise ValueError("ProRes 422 HQ requires a .mov output file.")

        encode_args, encoder_label = video_encode_args(
            self.settings.video_codec,
            prefer_hardware=self.settings.prefer_hardware_encode,
            crf=self.settings.crf,
            encode_preset=self.settings.encode_preset,
            source=media_props,
            encoders=available_ffmpeg_encoders(),
        )
        encode_filters = [value for value in [post_filter] if value]
        final_fps = float(source_fps)
        if interpolation_enabled:
            encode_filters.append(
                f"minterpolate=fps={self.settings.target_fps}:mi_mode=mci:mc_mode=aobmc:"
                "me_mode=bidir:vsbmc=1:scd=fdiff:scd_threshold=10"
            )
            final_fps = float(self.settings.target_fps)

        color_args = color_metadata_args(media_props)
        encode_command = [
            "ffmpeg", "-y", "-hide_banner", "-loglevel", "error",
            "-f", "rawvideo", "-pixel_format", "yuv444p16le", "-color_range", "tv",
        ]
        if matrix_tag := {"bt709": "bt709", "bt2020": "bt2020nc"}.get(matrix):
            encode_command += ["-colorspace", matrix_tag]
        encode_command += [
            "-video_size", f"{output_width}x{output_height}",
            "-framerate", f"{source_fps:.8f}", "-i", "pipe:0",
        ]
        encode_command += self._trim_input_args()
        encode_command += ["-i", str(input_path), "-map", "0:v:0"]
        if self.settings.include_audio:
            encode_command += ["-map", "1:a?"] if self.settings.preserve_media else ["-map", "1:a:0?"]
        if self.settings.preserve_media:
            encode_command += ["-map", "1:s?", "-map_metadata", "1", "-map_chapters", "1"]
            if suffix == ".mkv":
                encode_command += ["-map", "1:t?"]
        encode_command += encode_args
        if encode_filters:
            encode_command += ["-vf", ",".join(encode_filters)]
        encode_command += color_args + ["-color_range", "tv"]
        if self.settings.include_audio:
            encode_command += ["-c:a", "copy"]
        if self.settings.preserve_media and media_props.subtitle_streams:
            encode_command += ["-c:s", "mov_text" if suffix in {".mp4", ".mov"} else "copy"]
        if self.settings.preserve_media and suffix == ".mkv" and media_props.attachment_streams:
            encode_command += ["-c:t", "copy"]
        encode_command += ["-t", f"{work_duration:.6f}", "-max_muxing_queue_size", "4096"]
        if suffix in {".mp4", ".mov"}:
            encode_command += ["-movflags", "+faststart"]
        encode_command.append(str(output_path))

        self.log("[1/6] Streaming source frames as Y'CbCr (bounded memory)")
        self.log("[2/6] Fidelity restore (CUDA)" if cuda_worker is not None else "[2/6] Fidelity restore (DirectML)")
        self.log("[3/6] Post-processing in final FFmpeg graph" if post_filter else "[3/6] Post-processing skipped")
        self.log("[4/6] No intermediate video or frame checkpoint encode")
        self.log("[5/6] FFmpeg minterpolate in final graph" if interpolation_enabled else "[5/6] Interpolation skipped")
        self.log(f"[6/6] Single final encode and media mux — {encoder_label}")

        decoded_log = tempfile.TemporaryFile(mode="w+b")
        encoded_log = tempfile.TemporaryFile(mode="w+b")
        decoder = None
        encoder = None
        processed = 0
        try:
            encoder = subprocess.Popen(
                encode_command, stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, stderr=encoded_log,
                creationflags=_NO_WINDOW, bufsize=STREAM_PIPE_BUFSIZE,
            )
            self.current_process = encoder
            decoder = subprocess.Popen(
                decode_command, stdout=subprocess.PIPE, stderr=decoded_log, creationflags=_NO_WINDOW,
                bufsize=STREAM_PIPE_BUFSIZE,
            )
            if decoder.stdout is None or encoder.stdin is None:
                raise RuntimeError("Unable to open the restore streaming pipes")
            if cuda_worker is not None and (cuda_worker.stdin is None or cuda_worker.stdout is None):
                raise RuntimeError("Unable to open the CUDA restore worker pipes")

            def _terminate_all() -> None:
                for proc in (decoder, cuda_worker, encoder):
                    if proc is not None and proc.poll() is None:
                        try:
                            proc.terminate()
                        except Exception:
                            pass

            def _decode_one():
                raw_frame = self._read_exact(decoder.stdout, input_frame_bytes)
                if not raw_frame:
                    return None
                if len(raw_frame) != input_frame_bytes:
                    raise RuntimeError(
                        f"FFmpeg returned a partial raw frame ({len(raw_frame):,} of {input_frame_bytes:,} bytes)"
                    )
                if cuda_worker is not None:
                    if deinterlacer is not None:
                        planes = _np.frombuffer(raw_frame, dtype=sample_dtype).reshape(3, input_height, input_width)
                        return deinterlacer.process(planes).astype(sample_dtype, copy=False).tobytes(order="C")
                    return raw_frame
                planes = _np.frombuffer(raw_frame, dtype=sample_dtype).reshape(3, input_height, input_width)
                if deinterlacer is not None:
                    planes = deinterlacer.process(planes)
                return planes

            def _infer_one(item) -> bytes:
                if cuda_worker is not None:
                    cuda_worker.stdin.write(item)
                    cuda_worker.stdin.flush()
                    payload = self._read_exact(cuda_worker.stdout, output_frame_bytes)
                    if len(payload) != output_frame_bytes:
                        details = ""
                        if cuda_worker_log is not None:
                            cuda_worker_log.seek(0)
                            details = cuda_worker_log.read().decode("utf-8", errors="replace")[-4000:]
                        raise RuntimeError(f"CUDA restore worker returned a partial frame.\n{details}")
                    return payload
                assert runner is not None
                fused = runner.process(
                    item, matrix=matrix, detail=detail, chroma_mix=model.chroma_mix, cancel_event=self.stop_event
                )
                return fused.astype("<u2", copy=False).tobytes(order="C")

            def _encode_one(payload: bytes) -> None:
                encoder.stdin.write(payload)

            def _on_done(count: int) -> None:
                fraction = min(0.99, count / max(1, frame_count))
                self._set_stage_progress(1, fraction, stage_name="stream decode")
                self._set_stage_progress(2, fraction, stage_name="fidelity restore")
                self._set_stage_progress(6, fraction, stage_name="single final encode")

            processed = run_streaming_pipeline(
                decode_frame=_decode_one,
                infer_frame=_infer_one,
                encode_frame=_encode_one,
                stop_event=self.stop_event,
                queue_size=3,
                on_frame_done=_on_done,
                on_abort=_terminate_all,
            )

            decoder.stdout.close()
            decoder_code = decoder.wait()
            if cuda_worker is not None:
                cuda_worker.stdin.close()
                cuda_code = cuda_worker.wait(timeout=30)
                if cuda_code != 0:
                    details = ""
                    if cuda_worker_log is not None:
                        cuda_worker_log.seek(0)
                        details = cuda_worker_log.read().decode("utf-8", errors="replace")[-4000:]
                    raise RuntimeError(f"CUDA restore worker failed with exit code {cuda_code}.\n{details}")
            encoder.stdin.close()
            encoder_code = encoder.wait()
            self.current_process = None
            if decoder_code != 0 or encoder_code != 0:
                decoded_log.seek(0)
                encoded_log.seek(0)
                details = (decoded_log.read() + b"\n" + encoded_log.read()).decode("utf-8", errors="replace")[-6000:]
                raise RuntimeError(f"Restore pipeline failed (decoder={decoder_code}, encoder={encoder_code}).\n{details}")
        except Exception:
            for process in (decoder, cuda_worker, encoder):
                if process is not None and process.poll() is None:
                    process.terminate()
            raise
        finally:
            self.current_process = None
            decoded_log.close()
            encoded_log.close()
            if cuda_worker_log is not None:
                cuda_worker_log.close()

        if processed < 1 or not output_path.is_file():
            raise RuntimeError("Restore pipeline produced no output frames")
        output_duration = self.get_video_duration(output_path)
        self.log(
            f"Integrity check: expected {work_duration:.3f}s, output {output_duration:.3f}s, "
            f"drift {output_duration - work_duration:+.3f}s."
        )
        self.log(
            f"Frame summary: streamed {processed:,}, output {self.get_frame_count(output_path):,}, "
            f"output FPS {self.get_fps(output_path):.3f} (target {final_fps:.3f})"
        )
        for stage, label in ((1, "stream decode complete"), (2, "fidelity restore complete"),
                             (3, "post-processing complete"), (4, "frame stream complete"),
                             (5, "interpolation complete")):
            self._set_stage_progress(stage, 1.0, stage_name=label)
        self._emit_progress(100.0, stage_index=6, stage_fraction=1.0, stage_name="finalizing output")
        self.log("=" * 78)
        self.log("Completed successfully")
        self.log(f"Output: {output_path}")
        self.log(f"Output size: {output_path.stat().st_size / 1024**2:.2f} MB")
        self.log("=" * 78)

    @staticmethod
    def _replace_command_path(cmd: list[str], flag: str, value: Path) -> list[str]:
        updated = list(cmd)
        index = updated.index(flag) + 1
        updated[index] = str(value)
        return updated

    def _run_upscale_in_chunks(
        self,
        base_cmd: list[str],
        frames_in: Path,
        frames_out: Path,
        frame_count: int,
        engine_label: str,
        work_dir: Path,
    ) -> None:
        """Bound native-engine directory scans and make completed batches resumable."""
        candidates = sorted(
            item for item in frames_in.iterdir()
            if item.is_file() and item.suffix.lower() == f".{self.settings.image_format.lower()}"
        )
        total = max(1, len(candidates) or frame_count)
        chunk_size = max(30, int(self.settings.chunk_size))
        chunks_root = work_dir / "upscale_chunks"
        chunks_root.mkdir(parents=True, exist_ok=True)

        for chunk_index, start in enumerate(range(0, len(candidates), chunk_size), start=1):
            batch = candidates[start:start + chunk_size]
            missing = [item for item in batch if not (frames_out / item.name).is_file()]
            if not missing:
                if not self.settings.keep_intermediate:
                    for source in batch:
                        source.unlink(missing_ok=True)
                self._set_stage_progress(2, min(1.0, (start + len(batch)) / total), stage_name=f"{engine_label} upscale (resumed)")
                continue
            chunk_root = chunks_root / f"chunk_{chunk_index:06d}"
            chunk_in = chunk_root / "in"
            chunk_out = chunk_root / "out"
            chunk_in.mkdir(parents=True, exist_ok=True)
            chunk_out.mkdir(parents=True, exist_ok=True)
            for source in missing:
                link = chunk_in / source.name
                if not link.exists():
                    try:
                        os.link(source, link)
                    except OSError:
                        shutil.copy2(source, link)

            command = self._replace_command_path(base_cmd, "-i", chunk_in)
            command = self._replace_command_path(command, "-o", chunk_out)
            self._run_command(command, f"{engine_label} batch {chunk_index}", 2)
            for rendered in chunk_out.iterdir():
                if rendered.is_file():
                    destination = frames_out / rendered.name
                    if destination.exists():
                        destination.unlink()
                    rendered.replace(destination)
            incomplete = [item.name for item in missing if not (frames_out / item.name).is_file()]
            if incomplete:
                raise RuntimeError(
                    f"{engine_label} batch {chunk_index} did not render {len(incomplete)} frame(s); "
                    f"first missing frame: {incomplete[0]}"
                )
            if not self.settings.keep_intermediate:
                for source in batch:
                    source.unlink(missing_ok=True)
            completed = sum(1 for item in frames_out.iterdir() if item.is_file())
            self._set_stage_progress(2, min(1.0, completed / total), stage_name=f"{engine_label} upscale")
            shutil.rmtree(chunk_root, ignore_errors=True)

        shutil.rmtree(chunks_root, ignore_errors=True)
        completed = sum(1 for item in frames_out.iterdir() if item.is_file())
        if completed < frame_count:
            raise RuntimeError(f"{engine_label} produced {completed:,} of {frame_count:,} expected frames")

    @staticmethod
    def _checkpoint_load(path: Path) -> dict[str, object]:
        try:
            return json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            return {"completed": []}

    @staticmethod
    def _checkpoint_mark(path: Path, checkpoint: dict[str, object], stage: str, **values: object) -> None:
        completed = list(checkpoint.get("completed", []))
        if stage not in completed:
            completed.append(stage)
        checkpoint.update(values)
        checkpoint["completed"] = completed
        path.parent.mkdir(parents=True, exist_ok=True)
        temp_path = path.with_suffix(".tmp")
        temp_path.write_text(json.dumps(checkpoint, indent=2, sort_keys=True), encoding="utf-8")
        temp_path.replace(path)

    def _finalize_video_from_frames(
        self,
        *,
        source_frame_dir: Path,
        frame_pattern: str,
        frame_count: int,
        effective_source_fps: float,
        work_duration: float,
        input_path: Path,
        output_path: Path,
        work_dir: Path,
        checkpoint_path: Path,
        checkpoint: dict[str, object],
        media_props,
        interpolation_enabled: bool,
    ) -> None:
        """Interpolate before the only lossy encode, then preserve compatible streams."""
        self.log("[4/6] Preparing final frame stream (no intermediate H.264 encode)")
        self._set_stage_progress(4, 1.0, stage_name="frame stream ready")

        final_frame_dir = source_frame_dir
        final_pattern = frame_pattern
        final_fps = effective_source_fps
        encode_filter: str | None = None

        if interpolation_enabled and self.settings.interp_engine == INTERP_ENGINE_RIFE:
            self.log(f"[5/6] Frame interpolation — RIFE (model: {self.settings.rife_model})")
            rife_frames_out = work_dir / "rife_out"
            rife_frames_out.mkdir(exist_ok=True)
            if not _RIFE_EXE.exists():
                raise FileNotFoundError(f"rife-ncnn-vulkan.exe not found: {_RIFE_EXE}")
            rife_model_path = _RIFE_MODELS_DIR / self.settings.rife_model
            if not rife_model_path.exists():
                raise FileNotFoundError(f"RIFE model not found: {rife_model_path}")
            fps_factor = max(2, round(self.settings.target_fps / max(1.0, effective_source_fps)))
            expected_rife_frames = frame_count * fps_factor
            existing_rife_frames = sum(1 for item in rife_frames_out.iterdir() if item.suffix.lower() == ".png")
            if "interpolation" in checkpoint.get("completed", []) and existing_rife_frames >= expected_rife_frames - 2:
                self.log(f"[INFO] Resuming: reusing {existing_rife_frames:,} interpolated frames")
                self._set_stage_progress(5, 1.0, stage_name="RIFE interpolation (resumed)")
            else:
                rife_cmd = [
                    str(_RIFE_EXE),
                    "-i", str(source_frame_dir),
                    "-o", str(rife_frames_out),
                    "-m", str(rife_model_path),
                    "-f", "frame_%08d.png",
                    "-j", "4:4:4",
                ]
                if max(self.settings.target_width, self.settings.target_height) >= 1440:
                    rife_cmd.append("-u")
                rife_cmd.extend(["-n", str(expected_rife_frames)])
                self._run_command(
                    rife_cmd,
                    "RIFE interpolation",
                    5,
                    progress_mode="upscale",
                    progress_target=expected_rife_frames,
                    progress_path=rife_frames_out,
                )
                self._checkpoint_mark(checkpoint_path, checkpoint, "interpolation")
            final_frame_dir = rife_frames_out
            final_pattern = "frame_%08d.png"
            final_fps = float(self.settings.target_fps)
        elif interpolation_enabled:
            self.log("[5/6] Frame interpolation — FFmpeg minterpolate during final encode")
            encode_filter = (
                f"minterpolate=fps={self.settings.target_fps}:mi_mode=mci:mc_mode=aobmc:"
                "me_mode=bidir:vsbmc=1:scd=fdiff:scd_threshold=10"
            )
            final_fps = float(self.settings.target_fps)
            self._set_stage_progress(5, 1.0, stage_name="minterpolate planned")
        else:
            self.log("[5/6] Skipping interpolation")
            self._set_stage_progress(5, 1.0, stage_name="interpolation (skipped)")

        if self.settings.video_codec == "Image sequence (PNG)":
            sequence_dir = output_path.with_suffix("").with_name(output_path.stem + "_frames")
            sequence_dir.mkdir(parents=True, exist_ok=True)
            for index, source in enumerate(sorted(final_frame_dir.glob(final_pattern.replace("%08d", "*"))), start=1):
                destination = sequence_dir / f"frame_{index:08d}.png"
                if source.suffix.lower() == ".png":
                    shutil.copy2(source, destination)
                else:
                    self._run_command(
                        ["ffmpeg", "-y", "-hide_banner", "-loglevel", "error", "-i", str(source), str(destination)],
                        "image sequence conversion",
                        6,
                    )
            (sequence_dir / "media-properties.json").write_text(
                json.dumps(vars(media_props), indent=2, sort_keys=True), encoding="utf-8"
            )
            self.log(f"Image sequence written to: {sequence_dir}")
            self._emit_progress(100.0, stage_index=6, stage_fraction=1.0, stage_name="image sequence complete")
            return

        suffix = output_path.suffix.lower()
        if suffix not in {".mp4", ".mkv", ".mov"}:
            raise ValueError("Video output must use .mp4, .mkv, or .mov (or choose Image sequence).")
        if self.settings.video_codec == "ProRes 422 HQ" and suffix != ".mov":
            raise ValueError("ProRes 422 HQ requires a .mov output file.")

        encoders = available_ffmpeg_encoders()
        encode_args, encoder_label = video_encode_args(
            self.settings.video_codec,
            prefer_hardware=self.settings.prefer_hardware_encode,
            crf=self.settings.crf,
            encode_preset=self.settings.encode_preset,
            source=media_props,
            encoders=encoders,
        )
        self.log(f"[6/6] Final encode and media mux — {encoder_label}")
        command = [
            "ffmpeg", "-y", "-hide_banner", "-loglevel", "info",
            "-framerate", f"{final_fps:.8f}",
            "-i", str(final_frame_dir / final_pattern),
        ]
        command += self._trim_input_args()
        command += ["-i", str(input_path), "-map", "0:v:0"]
        if self.settings.include_audio:
            command += ["-map", "1:a?"] if self.settings.preserve_media else ["-map", "1:a:0?"]
        if self.settings.preserve_media:
            command += ["-map", "1:s?", "-map_metadata", "1", "-map_chapters", "1"]
            if suffix == ".mkv":
                command += ["-map", "1:t?"]
        command += encode_args
        if encode_filter:
            command += ["-vf", encode_filter]
        command += color_metadata_args(media_props)
        if self.settings.include_audio:
            command += ["-c:a", "copy"]
        if self.settings.preserve_media and media_props.subtitle_streams:
            command += ["-c:s", "mov_text" if suffix in {".mp4", ".mov"} else "copy"]
        if self.settings.preserve_media and suffix == ".mkv" and media_props.attachment_streams:
            command += ["-c:t", "copy"]
        command += ["-t", f"{work_duration:.6f}", "-max_muxing_queue_size", "4096"]
        if suffix in {".mp4", ".mov"}:
            command += ["-movflags", "+faststart"]
        command.append(str(output_path))
        self._run_command(command, "final encode and media mux", 6, progress_mode="time", progress_target=work_duration)
        self._checkpoint_mark(checkpoint_path, checkpoint, "finalize", output=str(output_path))

        output_duration = self.get_video_duration(output_path)
        duration_drift = output_duration - work_duration
        duration_drift_pct = (abs(duration_drift) / max(0.001, work_duration)) * 100.0
        output_fps = self.get_fps(output_path)
        output_frame_count = self.get_frame_count(output_path)
        self.log(
            f"Integrity check: expected {work_duration:.3f}s, output {output_duration:.3f}s, "
            f"drift {duration_drift:+.3f}s ({duration_drift_pct:.2f}%)."
        )
        self.log(
            f"Media preserved: audio={media_props.audio_streams if self.settings.include_audio else 0}, "
            f"subtitles={media_props.subtitle_streams if self.settings.preserve_media else 0}, "
            f"chapters={media_props.chapters if self.settings.preserve_media else 0}, "
            f"attachments={media_props.attachment_streams if self.settings.preserve_media and suffix == '.mkv' else 0}."
        )
        self.log(f"Frame summary: source {frame_count:,}, output {output_frame_count:,}, output FPS {output_fps:.3f}")
        if media_props.is_hdr or media_props.is_high_bit_depth:
            self.log(
                "[WARN] HDR/10-bit metadata and a 10-bit delivery codec were preserved, but current NCNN/Pillow "
                "AI inference is RGB 8-bit. Full precision HDR inference requires a future float/16-bit model path."
            )

        if not self.settings.keep_intermediate:
            self.log("Cleaning completed checkpoint workspace…")
            shutil.rmtree(work_dir, ignore_errors=True)
        self.log("=" * 78)
        self.log("Completed successfully")
        self.log(f"Output: {output_path}")
        self.log(f"Output size: {output_path.stat().st_size / 1024**2:.2f} MB")
        self.log("=" * 78)
        self._emit_progress(100.0, stage_index=6, stage_fraction=1.0, stage_name="finalizing output")

    def run(self) -> None:
        input_path = self.settings.input_video
        output_path = self.settings.output_video
        model_key = self.settings.model

        # Determine which binary family handles this model
        uses_restore = model_key in RESTORE_CATALOG
        uses_onnx = model_key in ONNX_MODEL_CATALOG or uses_restore
        uses_nvidia = model_key == NVIDIA_MODEL_KEY
        if uses_nvidia:
            worker = self._resolve_nvidia_worker()
            exe_path = Path(worker.command[0])
            exe_label = "NVIDIA RTX VSR"
        elif uses_restore:
            exe_path = _ONNX_MODELS_DIR / RESTORE_CATALOG[model_key].filename
            exe_label = "Fidelity Restore DirectML"
        elif uses_onnx:
            exe_path = _ONNX_MODELS_DIR / ONNX_MODEL_CATALOG[model_key].filename
            exe_label = "SPAN DirectML"
        elif model_key.startswith("realsr-"):
            exe_path = _REALSR_EXE
            exe_label = "RealSR"
        elif model_key.startswith("waifu2x-"):
            exe_path = _WAIFU2X_EXE
            exe_label = "Waifu2x"
        elif model_key.startswith("realcugan-"):
            exe_path = _REALCUGAN_EXE
            exe_label = "Real-CUGAN"
        elif model_key.startswith("srmd-"):
            exe_path = _SRMD_EXE
            exe_label = "SRMD"
        else:
            exe_path = _REALESRGAN_EXE
            exe_label = "Real-ESRGAN"

        self.log(f"[INFO] Upscale engine: {exe_label}  |  model: {model_key}")
        self.log(f"[INFO] Engine binary path: {exe_path}")

        if not input_path.exists():
            raise FileNotFoundError(f"Input video not found: {input_path}")
        if not exe_path.exists():
            raise FileNotFoundError(
                f"{exe_label} exe not found (looked in bundled/app paths; final candidate: {exe_path})\n"
                f"Reinstall the latest PixelForge AI build; the selected engine/model is missing."
            )

        if uses_nvidia:
            hardware = detect_nvidia_hardware()
            if not hardware.supported:
                raise RuntimeError(f"NVIDIA RTX VSR is unavailable: {hardware.reason}")
            self.log(
                f"[INFO] NVIDIA RTX hardware: {hardware.name} | driver={hardware.driver} | "
                f"VRAM={hardware.vram_mb} MiB | CUDA capability={hardware.compute_capability}"
            )
        elif uses_onnx:
            model = RESTORE_CATALOG.get(model_key) or ONNX_MODEL_CATALOG[model_key]
            self.log(
                f"[INFO] Modern model: {model.label} | license={model.license_name} | "
                f"attribution={model.attribution}"
            )
        elif model_key.startswith("realsr-"):
            self.log(f"[INFO] RealSR models dir: {_REALSR_MODELS_DIR}")
            if not _REALSR_MODELS_DIR.exists():
                raise FileNotFoundError(
                    f"RealSR models folder not found (final candidate: {_REALSR_MODELS_DIR})\n"
                    f"Expected folder 'realsr-models/' next to PixelForge-AI.exe containing models-DF2K/ and models-DF2K_JPEG/."
                )
            realsr_model_name = REALSR_MODEL_NAMES.get(model_key, "models-DF2K")
            realsr_model_path = _REALSR_MODELS_DIR / realsr_model_name
            if not realsr_model_path.exists():
                raise FileNotFoundError(
                    f"RealSR model subfolder '{realsr_model_name}' not found inside {_REALSR_MODELS_DIR}\n"
                    f"Make sure realsr-models/{realsr_model_name}/ contains the .bin and .param files."
                )
            self.log(f"[INFO] RealSR model subfolder: {realsr_model_path}")
        elif model_key.startswith("waifu2x-"):
            waifu_subdir, _noise = WAIFU2X_MODEL_CONFIGS.get(model_key, ("models-cunet", "3"))
            waifu_model_dir = _WAIFU2X_MODELS_DIR / waifu_subdir
            self.log(f"[INFO] Waifu2x models dir: {_WAIFU2X_MODELS_DIR}  |  subdir: {waifu_subdir}  |  noise level: {_noise}")
            if not _WAIFU2X_MODELS_DIR.exists():
                raise FileNotFoundError(
                    f"Waifu2x models root not found (final candidate: {_WAIFU2X_MODELS_DIR})\n"
                    f"Expected folder 'waifu2x-models/' next to PixelForge-AI.exe containing model subdirs."
                )
            if not waifu_model_dir.exists():
                raise FileNotFoundError(
                    f"Waifu2x model subfolder '{waifu_subdir}' not found inside {_WAIFU2X_MODELS_DIR}\n"
                    f"Make sure waifu2x-models/{waifu_subdir}/ contains the .bin and .param files."
                )
        elif model_key.startswith("realcugan-"):
            cfg = REALCUGAN_MODEL_CONFIGS.get(model_key)
            if not cfg:
                raise ValueError(f"Unknown Real-CUGAN model key: {model_key}")
            family_dir = _REALCUGAN_MODELS_DIR / f"models-{cfg['family']}"
            self.log(
                f"[INFO] Real-CUGAN models dir: {family_dir} | scale={cfg['scale']} noise={cfg['noise']}"
            )
            if not family_dir.exists():
                raise FileNotFoundError(
                    f"Real-CUGAN models folder not found: {family_dir}\n"
                    f"Expected realcugan-models/models-se (and models-pro) next to PixelForge-AI.exe."
                )
        elif model_key.startswith("srmd-"):
            cfg = SRMD_MODEL_CONFIGS.get(model_key)
            if not cfg:
                raise ValueError(f"Unknown SRMD model key: {model_key}")
            self.log(
                f"[INFO] SRMD models dir: {_SRMD_MODELS_DIR} | scale={cfg['scale']} noise={cfg['noise']}"
            )
            if not _SRMD_MODELS_DIR.exists():
                raise FileNotFoundError(
                    f"SRMD models folder not found: {_SRMD_MODELS_DIR}\n"
                    f"Expected models-srmd/ next to PixelForge-AI.exe."
                )
        else:
            self.log(f"[INFO] Real-ESRGAN models dir: {_REALESRGAN_MODELS_DIR}")
            if not _REALESRGAN_MODELS_DIR.exists():
                raise FileNotFoundError(
                    f"Real-ESRGAN models folder not found (final candidate: {_REALESRGAN_MODELS_DIR})\n"
                    f"Expected folder 'models/' next to PixelForge-AI.exe."
                )

        duration_full = self.get_video_duration(input_path)
        source_fps = self.get_fps(input_path)
        media_props = probe_media(input_path)
        source_r_fps_text = self._ffprobe_value(input_path, "r_frame_rate")
        source_r_fps = source_fps
        try:
            if "/" in source_r_fps_text:
                num, den = source_r_fps_text.split("/")
                den_value = float(den) if float(den) != 0 else 1.0
                source_r_fps = float(num) / den_value
            else:
                source_r_fps = float(source_r_fps_text)
        except Exception:
            source_r_fps = source_fps
        work_duration = duration_full
        if self.settings.start_time > 0:
            work_duration = max(0.1, duration_full - self.settings.start_time)
        if self.settings.clip_duration > 0:
            work_duration = min(work_duration, self.settings.clip_duration)

        frame_count = self.get_frame_count(input_path, duration_override=work_duration)
        initial_frame_count = frame_count
        interlace_plan = self._interlace_plan(input_path, media_props)
        pre_filter = self._build_pre_filter(media_props)
        if interlace_plan.get("active"):
            method = (
                "motion-compensated field reconstruction" if interlace_plan.get("mc") else "BWDIF"
            )
            self.log(
                f"[INFO] Interlaced source ({'TFF' if interlace_plan.get('tff') else 'BFF'}, "
                f"{interlace_plan.get('reason')}); automatic {method} active."
            )
        elif media_props.is_interlaced and not self.settings.auto_deinterlace:
            self.log("[WARN] Interlaced source detected but automatic deinterlacing is disabled.")
        elif media_props.is_interlaced:
            self.log(f"[INFO] Interlace flag ignored: {interlace_plan.get('reason')}.")
        post_filter = self._build_post_filter()
        interpolation_enabled = self.settings.enable_interpolation and self.settings.target_fps > int(round(source_fps))

        self._configure_stage_weights(
            frame_count=frame_count,
            work_duration=work_duration,
            source_fps=source_fps,
            post_enabled=bool(post_filter),
            interpolation_enabled=interpolation_enabled,
        )

        can_stream_ai = (
            (uses_onnx or uses_nvidia)
            and not self.is_image_input(input_path)
            and not self.is_image_output(output_path)
            and self.settings.video_codec != "Image sequence (PNG)"
            and not self.settings.keep_intermediate
            and not (interpolation_enabled and self.settings.interp_engine == INTERP_ENGINE_RIFE)
        )
        if can_stream_ai:
            if self.settings.resume_job:
                self.log(
                    "[INFO] Bounded-memory AI streaming selected. This path restarts the video after an "
                    "interruption; choose RIFE, image sequence, or Keep intermediate files when frame checkpoints "
                    "are required."
                )
            stream_runner = self._run_restore_streaming_video if uses_restore else self._run_onnx_streaming_video
            stream_runner(
                model_key=model_key,
                input_path=input_path,
                output_path=output_path,
                media_props=media_props,
                source_fps=source_fps,
                frame_count=frame_count,
                work_duration=work_duration,
                pre_filter=pre_filter,
                post_filter=post_filter,
                interpolation_enabled=interpolation_enabled,
            )
            return

        runtime_root = Path(tempfile.gettempdir()) / "pixelforge_runtime"
        runtime_root.mkdir(parents=True, exist_ok=True)
        job_payload = {
            key: str(value) if isinstance(value, Path) else value
            for key, value in vars(self.settings).items()
        }
        job_payload["input_mtime_ns"] = input_path.stat().st_mtime_ns
        job_key = hashlib.sha256(json.dumps(job_payload, sort_keys=True).encode("utf-8")).hexdigest()[:20]
        if self.settings.resume_job:
            work_dir = runtime_root / "jobs" / job_key
        else:
            stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            work_dir = runtime_root / f"pixelforge_work_{stamp}_{uuid.uuid4().hex[:8]}"
        frames_in = work_dir / "frames_in"
        frames_out = work_dir / "frames_out"
        frames_final = work_dir / "frames_final"
        work_dir.mkdir(parents=True, exist_ok=True)
        frames_in.mkdir(exist_ok=True)
        frames_out.mkdir(exist_ok=True)
        checkpoint_path = work_dir / "checkpoint.json"
        checkpoint = self._checkpoint_load(checkpoint_path) if self.settings.resume_job else {"completed": []}

        interpolation_factor = (
            max(2, round(self.settings.target_fps / max(1.0, source_fps)))
            if interpolation_enabled else 1
        )
        required_bytes = estimate_workspace_bytes(
            media_props.width,
            media_props.height,
            frame_count,
            self.settings.scale,
            image_format=self.settings.image_format,
            post_enabled=bool(post_filter),
            interpolation_factor=interpolation_factor,
        )
        required_bytes, free_bytes = ensure_workspace_capacity(work_dir, required_bytes)
        self.log(
            f"[INFO] Disk preflight passed: estimated {required_bytes / 1024**3:.1f} GiB required, "
            f"{free_bytes / 1024**3:.1f} GiB free."
        )

        frame_pattern = f"frame_%08d.{self.settings.image_format}"

        self.log("=" * 78)
        self.log("v11b Upscaling Pipeline Started")
        self.log(f"Input: {input_path}")
        self.log(f"Output: {output_path}")
        self.log(f"Estimated frames: {frame_count:,}")
        self.log(f"Source FPS (avg): {source_fps:.3f}")
        self.log(f"Source FPS (r_frame_rate): {source_r_fps:.3f}")
        if abs(source_r_fps - source_fps) > 0.5:
            self.log("[INFO] Variable frame rate input detected; extraction-based FPS is used to preserve expected duration.")
        self.log(f"Work directory: {work_dir}")
        self.log("=" * 78)
        self._emit_progress(0.0, stage_index=1, stage_fraction=0.0, stage_name="frame extraction")

        # 1) Extract frames
        frame_suffix = f".{self.settings.image_format}"
        decoded_names = {
            item.name for item in frames_in.iterdir()
            if item.is_file() and item.suffix.lower() == frame_suffix
        }
        enhanced_names = {
            item.name for item in frames_out.iterdir()
            if item.is_file() and item.suffix.lower() == frame_suffix
        }
        known_frame_names = decoded_names | enhanced_names
        extracted_existing = len(known_frame_names)
        extraction_resumed = "extraction" in checkpoint.get("completed", []) and extracted_existing > 0
        if extraction_resumed:
            self.log(
                f"[1/6] Resuming: reusing {len(decoded_names):,} decoded and "
                f"{len(enhanced_names):,} enhanced frame checkpoints"
            )
            self._set_stage_progress(1, 1.0, stage_name="frame extraction (resumed)")
        else:
            self.log("[1/6] Extracting frames")
            extract_cmd = ["ffmpeg", "-y", "-hide_banner", "-loglevel", "info"]
            extract_cmd += self._trim_input_args()
            if self.is_image_input(input_path):
                extract_cmd += ["-loop", "1"]
            extract_cmd += ["-i", str(input_path)]
            if self.is_image_input(input_path):
                extract_cmd += ["-frames:v", "1"]
            extract_cmd += ["-vsync", "0", "-fps_mode", "passthrough"]
            frame_deinterlacer = self._make_deinterlacer()
            extract_filters = [value for value in [pre_filter] if value]
            if frame_deinterlacer is not None:
                extract_filters.append(self._interlace_aware_format("rgb24"))
            if extract_filters:
                extract_cmd += ["-vf", ",".join(extract_filters)]
            if self.settings.image_format == "jpg":
                extract_cmd += ["-q:v", "2"]
            else:
                extract_cmd += ["-qscale:v", "1"]
            extract_cmd += [str(frames_in / frame_pattern)]
            self._run_command(extract_cmd, "frame extraction", 1, progress_mode="frames", progress_target=frame_count)
            if frame_deinterlacer is not None:
                self._mc_deinterlace_directory(frames_in, frame_deinterlacer)
            self._checkpoint_mark(checkpoint_path, checkpoint, "extraction")

        extracted_count = len({
            item.name for frame_dir in (frames_in, frames_out)
            for item in frame_dir.iterdir()
            if item.is_file() and item.suffix.lower() == frame_suffix
        })
        if extracted_count > 0:
            frame_count = extracted_count
        effective_source_fps = max(1.0, frame_count / max(0.1, work_duration))
        self.log(
            f"Frame extraction result: {frame_count:,} frames (initial estimate {initial_frame_count:,}), "
            f"effective FPS {effective_source_fps:.3f}"
        )

        interpolation_enabled = self.settings.enable_interpolation and self.settings.target_fps > int(round(effective_source_fps))
        self._configure_stage_weights(
            frame_count=frame_count,
            work_duration=work_duration,
            source_fps=effective_source_fps,
            post_enabled=bool(post_filter),
            interpolation_enabled=interpolation_enabled,
        )

        # 2) Upscale
        self.log(f"[2/6] {exe_label} upscaling")
        if uses_nvidia:
            self._upscale_nvidia_directory(frames_in, frames_out, frame_count)
            upscale_cmd = []
        elif uses_onnx:
            self._upscale_onnx_directory(model_key, frames_in, frames_out, frame_count)
            upscale_cmd = []
        elif model_key.startswith("waifu2x-"):
            waifu_subdir, waifu_noise = WAIFU2X_MODEL_CONFIGS.get(model_key, ("models-cunet", "3"))
            waifu_scale = self.settings.scale if self.settings.scale in (1, 2, 4, 8, 16, 32) else 2
            if waifu_scale != self.settings.scale:
                self.log(f"[INFO] Waifu2x does not support scale {self.settings.scale}x — using scale {waifu_scale}x instead.")
            upscale_cmd = [
                str(exe_path),
                "-i", str(frames_in),
                "-o", str(frames_out),
                "-n", waifu_noise,
                "-s", str(waifu_scale),
                "-m", str(_WAIFU2X_MODELS_DIR / waifu_subdir),
                "-f", self.settings.image_format,
                "-j", self.settings.threads,
            ]
        elif model_key.startswith("realsr-"):
            realsr_model_name = REALSR_MODEL_NAMES.get(model_key, "models-DF2K")
            upscale_cmd = [
                str(exe_path),
                "-i", str(frames_in),
                "-o", str(frames_out),
                "-m", str(_REALSR_MODELS_DIR / realsr_model_name),
                "-s", str(self.settings.scale),
                "-f", self.settings.image_format,
                "-j", self.settings.threads,
            ]
        elif model_key.startswith("realcugan-"):
            cfg = REALCUGAN_MODEL_CONFIGS[model_key]
            # -c 3 = strongest sync-gap (reduces anime flicker across adjacent frames)
            upscale_cmd = [
                str(exe_path),
                "-i", str(frames_in),
                "-o", str(frames_out),
                "-m", str(_REALCUGAN_MODELS_DIR / f"models-{cfg['family']}"),
                "-n", str(cfg["noise"]),
                "-s", str(cfg["scale"]),
                "-c", "3",
                "-f", self.settings.image_format,
                "-j", self.settings.threads,
            ]
        elif model_key.startswith("srmd-"):
            cfg = SRMD_MODEL_CONFIGS[model_key]
            upscale_cmd = [
                str(exe_path),
                "-i", str(frames_in),
                "-o", str(frames_out),
                "-m", str(_SRMD_MODELS_DIR),
                "-n", str(cfg["noise"]),
                "-s", str(cfg["scale"]),
                "-f", self.settings.image_format,
                "-j", self.settings.threads,
            ]
        else:
            upscale_cmd = [
                str(exe_path),
                "-i", str(frames_in),
                "-o", str(frames_out),
                "-m", str(_REALESRGAN_MODELS_DIR),
                "-n", model_key,
                "-s", str(self.settings.scale),
                "-f", self.settings.image_format,
                "-j", self.settings.threads,
            ]
        if upscale_cmd:
            self.log(f"[INFO] {exe_label} upscale cmd: {' '.join(str(a) for a in upscale_cmd)}")
            self._run_upscale_in_chunks(
                upscale_cmd,
                frames_in,
                frames_out,
                frame_count,
                exe_label,
                work_dir,
            )
        self._checkpoint_mark(checkpoint_path, checkpoint, "upscale")
        source_frame_dir = frames_out
        if post_filter:
            frames_final.mkdir(exist_ok=True)
            final_existing = sum(
                1 for item in frames_final.iterdir()
                if item.is_file() and item.suffix.lower() == f".{self.settings.image_format}"
            )
            if "post" in checkpoint.get("completed", []) and final_existing >= frame_count:
                self.log(f"[3/6] Resuming: reusing {final_existing:,} post-processed frames")
                self._set_stage_progress(3, 1.0, stage_name="post-processing (resumed)")
            else:
                self.log("[3/6] Post-processing (sharpen and/or final scale)")
                post_cmd = [
                    "ffmpeg", "-y", "-hide_banner", "-loglevel", "info",
                    "-i", str(frames_out / frame_pattern), "-vf", post_filter,
                ]
                if self.settings.image_format == "jpg":
                    post_cmd += ["-q:v", "2"]
                else:
                    post_cmd += ["-qscale:v", "1"]
                post_cmd += [str(frames_final / frame_pattern)]
                self._run_command(post_cmd, "post-processing", 3, progress_mode="frames", progress_target=frame_count)
                self._checkpoint_mark(checkpoint_path, checkpoint, "post")
            source_frame_dir = frames_final
        else:
            self.log("[3/6] Skipping post-processing (disabled)")
            self._set_stage_progress(3, 1.0, stage_name="post-processing (skipped)")

        if self.is_image_output(output_path) and (
            self.is_image_input(input_path) or self.settings.video_codec != "Image sequence (PNG)"
        ):
            self.log("[4/6] Writing image output (skipping video reassembly)")
            self._set_stage_progress(4, 1.0, stage_name="image export")
            self._set_stage_progress(5, 1.0, stage_name="interpolation (skipped)")
            self._export_single_frame_output(source_frame_dir, output_path)
            if not self.settings.keep_intermediate:
                self.log("Cleaning intermediate work folder...")
                for child in work_dir.rglob("*"):
                    if child.is_file():
                        child.unlink(missing_ok=True)
                for child in sorted(work_dir.rglob("*"), reverse=True):
                    if child.is_dir():
                        child.rmdir()
                work_dir.rmdir()
            output_size_mb = output_path.stat().st_size / (1024 * 1024)
            self.log("=" * 78)
            self.log("Completed successfully")
            self.log(f"Output: {output_path}")
            self.log(f"Output size: {output_size_mb:.2f} MB")
            self.log("=" * 78)
            self._emit_progress(100.0, stage_index=6, stage_fraction=1.0, stage_name="finalize")
            return

        self._finalize_video_from_frames(
            source_frame_dir=source_frame_dir,
            frame_pattern=frame_pattern,
            frame_count=frame_count,
            effective_source_fps=effective_source_fps,
            work_duration=work_duration,
            input_path=input_path,
            output_path=output_path,
            work_dir=work_dir,
            checkpoint_path=checkpoint_path,
            checkpoint=checkpoint,
            media_props=media_props,
            interpolation_enabled=interpolation_enabled,
        )
        return


class V11BApp(tk.Tk):
    def __init__(self) -> None:
        super().__init__()
        self.title("PixelForge AI")
        self._set_initial_window_size()
        self.minsize(1040, 640)

        self.log_queue: Queue[str] = Queue()
        self.stop_event = threading.Event()
        self.worker_thread: threading.Thread | None = None
        self.runner: PipelineRunner | None = None
        self.compare_worker_thread: threading.Thread | None = None

        self.compare_before_pil: Image.Image | None = None
        self.compare_after_pil: Image.Image | None = None
        self.compare_photo: ImageTk.PhotoImage | None = None
        self.compare_photo_large: ImageTk.PhotoImage | None = None
        self.header_logo_photo: tk.PhotoImage | None = None
        self.knightlogics_logo_photo: tk.PhotoImage | None = None
        self.header_registration_label: tk.Label | None = None
        self.window_icon_photo: tk.PhotoImage | None = None
        self.compare_window: tk.Toplevel | None = None
        self.billing_window: tk.Toplevel | None = None
        self.billing_debug_window: tk.Toplevel | None = None
        self.compare_canvas_large: tk.Canvas | None = None
        self.filmstrip_pcts: tuple[float, ...] = (25.0, 50.0, 75.0)
        self.filmstrip_source_images: dict[float, Image.Image] = {}
        self.filmstrip_frame_numbers: dict[float, int] = {}
        self.filmstrip_total_frames: int = 0
        self.filmstrip_buttons: list[ttk.Button] = []
        self.filmstrip_button_photos: list[ImageTk.PhotoImage | None] = [None, None, None]
        self.filmstrip_worker_thread: threading.Thread | None = None
        self._filmstrip_after_id: str | None = None
        self._filmstrip_regen_pending: bool = False
        self.compare_frame_index_var = tk.IntVar(value=1)
        self.compare_frame_label_var = tk.StringVar(value="Sample 2 of 3")
        self._source_preview_pil: Image.Image | None = None
        self._compare_cache: dict[str, tuple[Image.Image, Image.Image]] = {}
        self._compare_cache_key: str | None = None
        self._frame_slider_widget: ttk.Scale | None = None
        self._estimate_after_id: str | None = None
        self._compare_after_id: str | None = None
        self._compare_regen_pending: bool = False
        self.preview_cancel_event = threading.Event()
        self.preview_current_process: subprocess.Popen[str] | None = None
        self.preview_cancel_button: ttk.Button | None = None
        self.preview_progress_var = tk.DoubleVar(value=0.0)
        self.preview_status_var = tk.StringVar(value="Load a source to build three previews.")
        self.preview_crop_mode_var = tk.StringVar(value="Detail crop (fast)")
        self.preview_crop_center: tuple[float, float] = (0.5, 0.5)
        self._charged_token: str | None = None
        self._charged_credits: int = 0
        self._stop_requested_by_user: bool = False
        self._current_run_output: Path | None = None
        self._progress_stage_total: int = 6
        self._progress_current_stage: int = 0
        self._overall_progress_max: float = 0.0
        self._active_stage_pred_seconds: dict[int, float] = {}
        self._auto_threads_value: str = "2:2:2"
        self._system_profile_cache: dict[str, object] | None = None
        self._system_detection_started: bool = False
        self._update_check_after_id: str | None = None
        self._backup_email_prompt_shown_this_session: bool = False
        self._backup_email_prompt_active: bool = False
        self._checkout_pending: bool = False
        self._payment_poll_id: str | None = None
        self._payment_result_server: _PaymentResultServer | None = None
        self.stage_timing_profile_file = Path(__file__).with_name("v11b_stage_timing_profile.json")
        self.stage_timing_profile = self._load_stage_timing_profile()

        self.speed_profile_buttons: dict[str, ttk.Button] = {}
        self.nvidia_profile_button: ttk.Button | None = None
        self.upscaling_profile_buttons: dict[str, ttk.Button] = {}
        self.selected_speed_profile: str = "balanced"
        self.selected_upscaling_profile: str = "live"

        self.app_data_dir = _PERSISTENT_DATA_DIR
        self.nvidia_hardware: NvidiaHardware = detect_nvidia_hardware()
        self.nvidia_worker: NvidiaWorker | None = discover_nvidia_worker(_APP_DIR, self.app_data_dir)
        self.nvidia_auto_setup_marker = self.app_data_dir / "pixelforge_nvidia_auto_setup.json"
        self._nvidia_auto_install_active = False
        self.billing_tokens_file = self.app_data_dir / "pixelforge_billing_tokens.json"
        self.billing_audit_file = self.app_data_dir / "pixelforge_billing_audit.jsonl"
        self.billing_state_file = self.app_data_dir / "pixelforge_billing_state.json"
        self.billing_pending_commits_file = self.app_data_dir / "pixelforge_pending_commits.json"
        _migrate_legacy_data_file(
            self.billing_tokens_file,
            [
                Path(__file__).with_name("v11b_billing_tokens.json"),
                _APP_DIR / "v11b_billing_tokens.json",
            ],
        )
        _migrate_legacy_data_file(
            self.billing_audit_file,
            [
                Path(__file__).with_name("v11b_billing_audit.jsonl"),
                _APP_DIR / "v11b_billing_audit.jsonl",
            ],
        )
        _migrate_legacy_data_file(
            self.billing_state_file,
            [
                Path(__file__).with_name("v11b_billing_state.json"),
                _APP_DIR / "v11b_billing_state.json",
            ],
        )

        self.billing_store = BillingStore(
            self.billing_tokens_file,
            self.billing_audit_file,
        )
        self.machine_id = _pixelforge_machine_id()
        configured_billing_api = os.environ.get(
            "V11B_BILLING_API_BASE", "https://knightlogics.com"
        ).strip()
        developer_mode_enabled = _env_is_truthy(
            _env_first(["V11B_DEV_MODE", "PIXELFORGE_DEV_MODE"], "0")
        )
        embedded_billing_requested = configured_billing_api.lower() in {
            "",
            "embedded://local",
            "local",
            "embedded",
        }
        developer_local_billing = developer_mode_enabled and embedded_billing_requested
        # Old developer billing.env files commonly point at embedded://local. A
        # production build must ignore that legacy value instead of crashing or
        # silently falling back to a client-controlled credit ledger.
        self.billing_api_default = (
            "embedded://local"
            if developer_local_billing
            else (
                "https://knightlogics.com"
                if embedded_billing_requested
                else configured_billing_api
            )
        )
        self.local_billing_backend = EmbeddedBillingBackend(self.billing_store)
        self.billing_backend = (
            self.local_billing_backend
            if developer_local_billing
            else RemoteBillingBackend(self.billing_api_default, self.machine_id, APP_VERSION)
        )
        self.free_trial_credits = max(0, int(os.environ.get("V11B_FREE_TRIAL_CREDITS", "8")))
        self._active_reservation_id = ""
        self.telemetry_enabled = not _env_is_truthy(os.environ.get("V11B_DISABLE_ANONYMOUS_DIAGNOSTICS", "0"))
        self.telemetry_first_launch_file = self.app_data_dir / "pixelforge_first_launch_recorded"
        self.smtp_host = ""
        self.smtp_port = 587
        self.smtp_user = ""
        self.smtp_pass = ""
        self.smtp_from = ""
        self.smtp_retry_attempts = 3
        self.smtp_retry_delay_sec = 1.5
        self.smtp_configured = False
        self._refresh_smtp_config()

        self._build_variables()
        self._configure_theme()
        self._configure_window_icons()
        self._build_ui()
        self._configure_window_icons()
        self._fit_window_to_content()
        self.after(50, self._ensure_window_visible)
        self.after(100, self._refresh_billing_status_async)
        self._start_system_detection()
        self.after(120, self._poll_log_queue)
        self.after(1200, self._start_update_checks)
        self.after(2400, self._maybe_offer_nvidia_auto_setup)
        if self._use_embedded_billing():
            self.after(1800, self._prompt_backup_email_on_login)
        self.after(500, self._record_startup_telemetry)
        self.after(900, self._retry_pending_billing_commits_async)

    def _set_initial_window_size(self) -> None:
        work_x, work_y, work_w, work_h = self._visible_work_area()
        width = min(1500, max(1120, int(work_w * 0.94)))
        height = min(900, max(680, int(work_h * 0.94)))
        width = min(width, max(800, work_w - 12))
        height = min(height, max(600, work_h - 12))
        x = work_x + max(0, (work_w - width) // 2)
        y = work_y + max(0, (work_h - height) // 2)
        self.geometry(f"{width}x{height}+{x}+{y}")

    def _visible_work_area(self) -> tuple[int, int, int, int]:
        """Return the usable primary-screen area, excluding the Windows taskbar."""
        screen_w = max(800, int(self.winfo_screenwidth()))
        screen_h = max(600, int(self.winfo_screenheight()))
        if os.name == "nt":
            try:
                import ctypes

                class _Rect(ctypes.Structure):
                    _fields_ = [
                        ("left", ctypes.c_long),
                        ("top", ctypes.c_long),
                        ("right", ctypes.c_long),
                        ("bottom", ctypes.c_long),
                    ]

                rect = _Rect()
                if ctypes.windll.user32.SystemParametersInfoW(0x0030, 0, ctypes.byref(rect), 0):
                    width = int(rect.right - rect.left)
                    height = int(rect.bottom - rect.top)
                    if width >= 800 and height >= 560:
                        return int(rect.left), int(rect.top), width, height
            except Exception:
                pass
        return 0, 0, screen_w, screen_h

    def _clamp_window_to_visible_screen(self, width: int, height: int, x: int, y: int) -> tuple[int, int, int, int]:
        work_x, work_y, screen_w, screen_h = self._visible_work_area()
        width = min(width, max(800, screen_w - 8))
        height = min(height, max(600, screen_h - 8))
        min_visible_x = min(80, max(0, width - 120))
        min_visible_y = work_y
        max_x = work_x + max(0, screen_w - min_visible_x)
        max_y = work_y + max(0, screen_h - 80)
        if x < work_x - width + min_visible_x or x > max_x or y < min_visible_y or y > max_y:
            x = work_x + max(0, (screen_w - width) // 2)
            y = work_y + max(0, (screen_h - height) // 2)
        else:
            x = max(work_x - width + min_visible_x, min(x, max_x))
            y = max(min_visible_y, min(y, max_y))
        return width, height, x, y

    def _ensure_window_visible(self) -> None:
        try:
            self.update_idletasks()
            if self.state() == "iconic":
                self.deiconify()
            parts = self.geometry().split("+")
            size = parts[0].split("x")
            width = int(size[0])
            height = int(size[1])
            x = int(parts[1]) if len(parts) > 1 else 0
            y = int(parts[2]) if len(parts) > 2 else 0
            width, height, x, y = self._clamp_window_to_visible_screen(width, height, x, y)
            self.geometry(f"{width}x{height}+{x}+{y}")
            self.lift()
            self.attributes("-topmost", True)
            self.after(350, lambda: self.attributes("-topmost", False))
            self.focus_force()
        except Exception:
            pass

    def _fit_window_to_content(self) -> None:
        self.update_idletasks()
        _work_x, _work_y, screen_w, screen_h = self._visible_work_area()
        req_w = self.winfo_reqwidth() + 24
        req_h = self.winfo_reqheight() + 24
        footer_visible = hasattr(self, "footer_frame") and bool(self.footer_frame.winfo_manager())
        min_w = 1280 if footer_visible else 1040
        min_h = 680 if footer_visible else 640
        width = min(max(req_w, min_w), max(800, screen_w - 12))
        height = min(max(req_h, min_h), max(600, screen_h - 12))
        x = self.winfo_x()
        y = self.winfo_y()
        width, height, x, y = self._clamp_window_to_visible_screen(width, height, x, y)
        self.geometry(f"{width}x{height}+{x}+{y}")

    def _start_update_checks(self) -> None:
        """Run update check at startup, then periodically while the app is open."""
        if not UPDATER_AVAILABLE:
            self.log_queue.put("[WARN] Updater module unavailable; auto-update checks are disabled.")
            return
        try:
            updater.check_for_updates(self, APP_VERSION)
            self.log_queue.put("[INFO] Auto-update check started.")
        except Exception as exc:
            self.log_queue.put(f"[WARN] Auto-update check failed to start: {exc}")

        # Re-check every 45 minutes while app remains open.
        self._update_check_after_id = self.after(45 * 60 * 1000, self._start_update_checks)

    def _build_variables(self) -> None:
        default_preset = get_profile_preset("balanced", "live")
        self.input_video_var = tk.StringVar(value="")
        self.output_video_var = tk.StringVar(value="")

        self.model_var = tk.StringVar(value=str(default_preset["model"]))
        self.model_display_var = tk.StringVar(value=MODEL_KEY_TO_LABEL[self.model_var.get()])
        self.scale_var = tk.IntVar(value=int(default_preset["scale"]))
        self.image_format_var = tk.StringVar(value=str(default_preset["image_format"]))
        self._auto_threads_value = self._recommend_realesrgan_threads()
        self.threads_var = tk.StringVar(value=self._auto_threads_value)

        self.start_time_var = tk.DoubleVar(value=0.0)
        self.clip_duration_var = tk.DoubleVar(value=0.0)

        self.denoise_var = tk.DoubleVar(value=float(default_preset["denoise"]))
        self.enable_color_var = tk.BooleanVar(value=bool(default_preset["enable_color"]))
        self.vibrance_var = tk.DoubleVar(value=float(default_preset["vibrance"]))
        self.contrast_var = tk.DoubleVar(value=float(default_preset["contrast"]))
        self.brightness_var = tk.DoubleVar(value=float(default_preset["brightness"]))
        self.saturation_var = tk.DoubleVar(value=float(default_preset["saturation"]))
        self.gamma_var = tk.DoubleVar(value=float(default_preset["gamma"]))

        self.enable_sharpen_var = tk.BooleanVar(value=bool(default_preset["enable_sharpen"]))
        self.cas_strength_var = tk.DoubleVar(value=float(default_preset["cas_strength"]))
        self.unsharp1_var = tk.DoubleVar(value=float(default_preset["unsharp1"]))
        self.unsharp2_var = tk.DoubleVar(value=float(default_preset["unsharp2"]))

        self.enable_interpolation_var = tk.BooleanVar(value=bool(default_preset["enable_interpolation"]))
        self.auto_deinterlace_var = tk.BooleanVar(value=bool(default_preset["auto_deinterlace"]))
        self.protect_high_bit_precision_var = tk.BooleanVar(value=True)
        self.interp_engine_var = tk.StringVar(value=INTERP_ENGINE_RIFE)
        self.rife_model_var = tk.StringVar(value=str(default_preset["rife_model"]))
        self.rife_model_display_var = tk.StringVar(
            value=RIFE_MODEL_KEY_TO_LABEL.get(str(default_preset["rife_model"]), RIFE_MODEL_KEY_TO_LABEL["rife-v4.25"])
        )
        self.target_fps_var = tk.IntVar(value=int(default_preset["target_fps"]))
        self.frame_rate_target_var = tk.StringVar(value="Keep source")
        self.nvidia_vsr_mode_var = tk.StringVar(value="auto-standard")

        self.apply_final_scale_var = tk.BooleanVar(value=bool(default_preset["apply_final_scale"]))
        self.preserve_aspect_ratio_var = tk.BooleanVar(value=True)
        self.target_width_var = tk.IntVar(value=1920)
        self.target_height_var = tk.IntVar(value=1080)

        self.crf_var = tk.IntVar(value=int(default_preset["crf"]))
        self.encode_preset_var = tk.StringVar(value=str(default_preset["encode_preset"]))
        self.video_codec_var = tk.StringVar(value="Auto (best local)")
        self.prefer_hardware_encode_var = tk.BooleanVar(value=True)
        self.preserve_media_var = tk.BooleanVar(value=True)
        self.chunk_size_var = tk.IntVar(value=240)
        self.resume_job_var = tk.BooleanVar(value=True)
        self.include_audio_var = tk.BooleanVar(value=True)
        self.keep_intermediate_var = tk.BooleanVar(value=False)
        self.output_target_var = tk.StringVar(value="Same resolution")

        self.estimate_var = tk.StringVar(value="Select input to calculate expected processing time.")
        self.estimate_summary_var = tk.StringVar(value="")
        self.estimate_source_var = tk.StringVar(value="")
        self.estimate_spec_var = tk.StringVar(value="")
        self.estimate_stage_var = tk.StringVar(value="")
        self.estimate_tips_var = tk.StringVar(value="")
        self.compare_slider_var = tk.DoubleVar(value=50.0)
        self.compare_frame_pct_var = tk.DoubleVar(value=50.0)
        self.profile_summary_var = tk.StringVar(value="")
        self.profile_guidance_var = tk.StringVar(value="")
        self.quality_guard_notice_var = tk.StringVar(value="")
        self._current_media_properties = None
        self._current_media_properties_path = ""
        self.compare_dragging = False
        self.compare_hover_near_line = False
        self.compare_separator_x = 0

        default_api = self.billing_api_default
        self.billing_api_base_var = tk.StringVar(value=default_api)
        self.billing_token_var = tk.StringVar(value=os.environ.get("V11B_BILLING_TOKEN", ""))
        self.checkout_credits_var = tk.IntVar(value=30)
        self.checkout_session_var = tk.StringVar(value="")
        self.checkout_url_var = tk.StringVar(value="")
        self.checkout_amount_cents_override: int | None = None
        self.checkout_package_name_override: str = ""
        self.debug_dev_bypass_var = tk.BooleanVar(
            value=_env_is_truthy(_env_first(["V11B_DEV_MODE", "PIXELFORGE_DEV_MODE"], "0"))
        )
        self.debug_stripe_mode_var = tk.StringVar(value=f"mode={getattr(self.billing_backend, 'stripe_mode', 'unknown')}")
        self.debug_key_hint_var = tk.StringVar(value="key=not loaded")
        self.debug_smtp_status_var = tk.StringVar(value="smtp=unknown")
        self.header_registration_var = tk.StringVar(value="Account ready")
        self._header_email_registered: bool = False
        self.billing_status_var = tk.StringVar(value="Billing: Ready. Select a package and click Start Checkout.")
        self.available_credits_var = tk.StringVar(value="0")
        self.credit_quote_var = tk.StringVar(value="Render cost: select an input video to estimate credits.")
        self.start_button_credit_var = tk.StringVar(value="(0 credits)")
        self.total_progress_var = tk.DoubleVar(value=0.0)
        self.total_progress_label_var = tk.StringVar(value="0%")
        self.progress_stage_label_var = tk.StringVar(value="Stage 0/6")
        self.progress_overall_label_var = tk.StringVar(value="Overall 0%")
        self.recovery_email_var = tk.StringVar(value="")
        self.access_code_input_var = tk.StringVar(value="")
        self.credit_code_var = tk.StringVar(value="")
        self.admin_code_var = tk.StringVar(value="TEST10")
        self.admin_code_credits_var = tk.IntVar(value=10)
        self.advanced_visible_var = tk.BooleanVar(value=False)
        self.advanced_window: tk.Toplevel | None = None
        self.advanced_overrides_active = False
        self._advanced_window_snapshot: dict[str, object] | None = None
        self._advanced_window_previous_override_state = False

        self._load_billing_state()
        if not self.billing_token_var.get().strip():
            self.billing_token_var.set(self._generate_billing_token())
        if self._use_embedded_billing():
            self._ensure_free_trial_for_token(self.billing_token_var.get().strip())
        if self._use_embedded_billing():
            self._refresh_billing_status(silent=True)

    def _configure_theme(self) -> None:
        self.configure(bg="#0b1220")
        style = ttk.Style(self)
        style.theme_use("clam")

        field_bg = "#e8eef7"
        field_fg = "#0b1220"
        panel = "#121a2b"
        root_bg = "#0b1220"
        accent = "#2ad4a3"
        accent_dim = "#1a9f78"
        text = "#e6eefc"
        muted = "#9aafcc"

        style.configure("Root.TFrame", background=root_bg)
        style.configure("Panel.TFrame", background=panel)
        style.configure("TFrame", background=panel)
        style.configure(
            "Card.TLabelframe",
            background=panel,
            foreground="#8fd6ff",
            bordercolor="#2a3f63",
            relief="solid",
            borderwidth=1,
        )
        style.configure("Card.TLabelframe.Label", background=panel, foreground="#8fd6ff", font=("Segoe UI", 10, "bold"))
        style.configure("TLabel", background=panel, foreground=text, font=("Segoe UI", 9))
        style.configure("Hint.TLabel", background=panel, foreground=muted, font=("Segoe UI", 9))
        style.configure("Value.TLabel", background=panel, foreground=accent, font=("Segoe UI", 9, "bold"))
        style.configure("Section.TLabel", background=panel, foreground="#c5d7f2", font=("Segoe UI", 9, "bold"))

        style.configure(
            "TButton",
            background="#156b52",
            foreground="#f2fffa",
            bordercolor="#3db892",
            lightcolor="#2a9a74",
            darkcolor="#0d4a38",
            relief="flat",
            padding=(12, 7),
            font=("Segoe UI", 9),
        )
        style.map(
            "TButton",
            background=[("active", "#1b8364"), ("pressed", "#115743")],
            foreground=[("active", "#ffffff"), ("pressed", "#e8fff6")],
        )
        style.configure(
            "Accent.TButton",
            background=accent,
            foreground="#042419",
            bordercolor="#b8ffe0",
            lightcolor="#6aefc4",
            darkcolor=accent_dim,
            relief="flat",
            padding=(14, 8),
            font=("Segoe UI", 10, "bold"),
        )
        style.map(
            "Accent.TButton",
            background=[("active", "#45e7b4"), ("pressed", "#1fb888")],
            foreground=[("active", "#031910"), ("pressed", "#042419")],
        )
        style.configure(
            "Danger.TButton",
            background="#b93838",
            foreground="#fff5f5",
            bordercolor="#ef8f8f",
            lightcolor="#d45454",
            darkcolor="#812424",
            relief="flat",
            padding=(12, 7),
        )
        style.map(
            "Danger.TButton",
            background=[("active", "#d04848"), ("pressed", "#962c2c")],
            foreground=[("active", "#ffffff"), ("pressed", "#fff4f4")],
        )

        style.configure(
            "Profile.TButton",
            background="#18324f",
            foreground="#d7e7fb",
            bordercolor="#355985",
            lightcolor="#25466b",
            darkcolor="#102338",
            relief="flat",
            padding=(10, 8),
            font=("Segoe UI", 9),
        )
        style.map(
            "Profile.TButton",
            background=[("active", "#214266"), ("pressed", "#152a43")],
            foreground=[("active", "#ffffff"), ("pressed", "#d7e7fb")],
        )
        style.configure(
            "ProfileSelected.TButton",
            background=accent,
            foreground="#042419",
            bordercolor="#b8ffe0",
            lightcolor="#6aefc4",
            darkcolor=accent_dim,
            relief="flat",
            padding=(10, 8),
            font=("Segoe UI", 9, "bold"),
        )
        style.map(
            "ProfileSelected.TButton",
            background=[("active", "#45e7b4"), ("pressed", "#1fb888")],
            foreground=[("active", "#031910"), ("pressed", "#042419")],
        )
        style.configure("TNotebook", background="#0f1728", bordercolor="#284568")
        style.configure("TNotebook.Tab", background="#1a2740", foreground="#cde2ff", padding=(14, 7), font=("Segoe UI", 9))
        style.map("TNotebook.Tab", background=[("selected", "#2a4f7f")])
        style.configure(
            "Total.Horizontal.TProgressbar",
            troughcolor="#0d1626",
            background=accent,
            bordercolor="#355c93",
            lightcolor="#77ffd0",
            darkcolor=accent_dim,
        )
        style.configure(
            "Horizontal.TScale",
            background=panel,
            troughcolor="#1a2740",
            bordercolor="#2a3f63",
            lightcolor=accent,
            darkcolor=accent_dim,
            sliderthickness=16,
        )

        style.configure("TEntry", fieldbackground=field_bg, foreground=field_fg, padding=4)
        style.configure("TSpinbox", fieldbackground=field_bg, foreground=field_fg, arrowsize=12, padding=3)
        style.configure(
            "TCombobox",
            fieldbackground=field_bg,
            foreground=field_fg,
            background=field_bg,
            arrowcolor="#0d1b30",
            padding=3,
        )
        style.map(
            "TCombobox",
            fieldbackground=[("readonly", field_bg), ("!disabled", field_bg)],
            foreground=[("readonly", field_fg), ("!disabled", field_fg)],
        )
        style.configure("TCheckbutton", background=panel, foreground=text, font=("Segoe UI", 9))
        style.configure("BillingHero.TFrame", background="#13243d")
        style.configure("BillingActions.TFrame", background="#0f1829")
        style.configure("BillingStatus.TFrame", background="#0d1626")
        style.configure("BillingHeroTitle.TLabel", background="#13243d", foreground="#f5fbff", font=("Segoe UI", 18, "bold"))
        style.configure("BillingHeroSub.TLabel", background="#13243d", foreground="#b7ccea", font=("Segoe UI", 10))
        style.configure("BillingSectionTitle.TLabel", background=root_bg, foreground="#ecf6ff", font=("Segoe UI", 12, "bold"))
        style.configure("BillingStatus.TLabel", background="#0d1626", foreground="#d8e6ff")
        style.configure("BillingMuted.TLabel", background="#0f1829", foreground="#96abc9")

    def _build_ui(self) -> None:
        top = ttk.Frame(self, padding=6, style="Root.TFrame")
        top.pack(fill=BOTH, expand=True)

        self._build_app_header(top)

        content = ttk.Frame(top, style="Root.TFrame")
        content.pack(fill=BOTH, expand=True, pady=(6, 0))

        left_panel = ttk.Frame(content, style="Panel.TFrame")
        left_panel.pack(side=LEFT, fill=BOTH, expand=True)
        self.main_content_frame = content
        self.left_panel = left_panel

        right_panel = ttk.Frame(content, style="Panel.TFrame")
        right_panel.pack(side=RIGHT, fill=BOTH, expand=True, padx=(6, 0))
        self.right_panel = right_panel

        # Allocate the Run card first at the bottom so variable-length guidance
        # cannot push the primary action below the visible work area.
        self._build_action_section(left_panel)
        self._build_input_section(left_panel)
        self._build_profile_section(left_panel)
        self._build_settings_notebook(left_panel)

        self._build_compare_panel(right_panel)
        self._build_log_panel(right_panel)

        self._build_footer(top)

    def _configure_window_icons(self) -> None:
        icon_base = _resolve_runtime_path("assets/icons")
        icon_ico_candidates = [
            icon_base / "pixelforge_app.ico",
            _resolve_runtime_path("pixelforge_app.ico"),
            _APP_DIR / "assets" / "icons" / "pixelforge_app.ico",
        ]
        for ico_path in icon_ico_candidates:
            if not ico_path.exists():
                continue
            try:
                self.iconbitmap(default=str(ico_path))
                break
            except Exception:
                continue

        icon_photo_candidates = [
            icon_base / "pixelforge_icon_32.png",
            icon_base / "pixelforge_icon_48.png",
            icon_base / "pixelforge_icon_64.png",
            Path(__file__).with_name("pixelforge_logo.png"),
        ]
        self.window_icon_photo = self._load_logo_photo(icon_photo_candidates, max_width=64, max_height=64)
        if self.window_icon_photo is not None:
            try:
                self.iconphoto(False, self.window_icon_photo)
                self.iconphoto(True, self.window_icon_photo)
            except Exception:
                pass

    def _load_logo_photo(self, candidates: list[Path], max_width: int, max_height: int):
        for logo_path in candidates:
            if not logo_path.exists():
                continue
            try:
                if PIL_AVAILABLE:
                    image = Image.open(logo_path).convert("RGBA")
                    alpha_bbox = image.getchannel("A").getbbox()
                    if alpha_bbox:
                        image = image.crop(alpha_bbox)
                    image.thumbnail((max_width, max_height), RESAMPLE_FILTER)
                    return ImageTk.PhotoImage(image)

                logo_img = tk.PhotoImage(file=str(logo_path))
                width_factor = max(1, math.ceil(logo_img.width() / max_width))
                height_factor = max(1, math.ceil(logo_img.height() / max_height))
                factor = max(width_factor, height_factor)
                if factor > 1:
                    logo_img = logo_img.subsample(factor, factor)
                return logo_img
            except Exception:
                continue
        return None

    def _set_header_registration_state(self, is_registered: bool, linked_email: str = "") -> None:
        self._header_email_registered = bool(is_registered)
        if linked_email:
            self.recovery_email_var.set(linked_email)

        if not self._use_embedded_billing():
            self.header_registration_var.set("✓ Purchase protected" if self._header_email_registered else "✓ Trial active")
            if self.header_registration_label is not None:
                self.header_registration_label.configure(
                    fg="#39d98a",
                    cursor="arrow",
                    font=("Segoe UI", 8, "bold"),
                )
                self.header_registration_label.unbind("<Button-1>")
            return

        if self._header_email_registered:
            self.header_registration_var.set("✓ Registered")
        else:
            self.header_registration_var.set("X Not Registered")

        if self.header_registration_label is None:
            return

        if self._header_email_registered:
            self.header_registration_label.configure(
                fg="#39d98a",
                cursor="arrow",
                font=("Segoe UI", 8, "bold"),
            )
            self.header_registration_label.unbind("<Button-1>")
        else:
            self.header_registration_label.configure(
                fg="#ff6b6b",
                cursor="hand2",
                font=("Segoe UI", 8, "underline"),
            )
            self.header_registration_label.bind("<Button-1>", self._manual_register_email_from_header)

    def _manual_register_email_from_header(self, _event=None) -> None:
        if not self._use_embedded_billing():
            messagebox.showinfo(
                "Account Protection",
                "Your purchase email is collected by secure checkout and linked automatically. No manual registration is needed.",
            )
            return
        token = self.billing_token_var.get().strip()
        if not token:
            token = self._generate_billing_token()
            self.billing_token_var.set(token)

        if not is_valid_paid_access_token(token):
            messagebox.showwarning(
                "Invalid Token",
                "Generate or enter a valid access token first, then register your email.",
            )
            return

        parent = self.billing_window if self.billing_window and self.billing_window.winfo_exists() else self
        default_email = self.recovery_email_var.get().strip()
        email = simpledialog.askstring(
            "Register Email",
            "Enter your email to register this account for restore/recovery:",
            initialvalue=default_email,
            parent=parent,
        )
        if email is None:
            return

        normalized = self._normalize_email(email)
        if not normalized:
            messagebox.showwarning("Email Required", "Enter a valid email address.", parent=parent)
            return

        self.recovery_email_var.set(normalized)
        ok, msg = self._link_email_to_current_token(email_override=normalized, show_feedback=False)
        if not ok:
            messagebox.showwarning("Registration Failed", msg, parent=parent)
            return

        self._set_header_registration_state(True, normalized)
        messagebox.showinfo("Registered", "Email registered successfully for this account.", parent=parent)

    def _build_app_header(self, parent: ttk.Frame) -> None:
        header = ttk.Frame(parent, style="Panel.TFrame")
        header.pack(fill=X)
        header.columnconfigure(1, weight=1)

        logo_label = tk.Label(header, bg="#121a2b")
        logo_label.grid(row=0, column=0, rowspan=2, sticky="nw", padx=(8, 10), pady=(0, 0))

        logo_candidates = [
            Path(__file__).with_name("assets") / "icons" / "pixelforge_logo_header_cropped.png",
            Path(__file__).with_name("assets") / "pixelforge_logo.png",
            Path(__file__).with_name("pixelforge_logo.png"),
        ]
        self.header_logo_photo = self._load_logo_photo(logo_candidates, max_width=210, max_height=58)
        if self.header_logo_photo is not None:
            logo_label.configure(image=self.header_logo_photo)

        tk.Label(
            header,
            text="PixelForge AI",
            fg="#f2f7ff",
            bg="#121a2b",
            font=("Segoe UI", 16, "bold"),
            anchor="w",
        ).grid(row=0, column=1, sticky="nw", pady=(0, 0))

        tk.Label(
            header,
            text="Professional AI upscaling · restore · finish",
            fg="#8fa6c4",
            bg="#121a2b",
            font=("Segoe UI", 9),
            anchor="w",
        ).grid(row=1, column=1, sticky="nw", pady=(1, 0))

        built_by = ttk.Frame(header, style="Panel.TFrame")
        built_by.grid(row=0, column=2, rowspan=2, sticky="ne", padx=(8, 10), pady=(0, 0))

        built_row = ttk.Frame(built_by, style="Panel.TFrame")
        built_row.pack(anchor="e")

        tk.Label(
            built_row,
            text="Built By",
            fg="#9ab6d9",
            bg="#121a2b",
            font=("Segoe UI", 8, "bold"),
            anchor="e",
        ).pack(side=LEFT, padx=(0, 6))

        kl_logo_label = tk.Label(built_row, bg="#121a2b")
        kl_logo_label.pack(side=LEFT, padx=(0, 6))

        knight_logo_candidates = [
            Path(__file__).with_name("knightlogics-logo.png"),
        ]
        self.knightlogics_logo_photo = self._load_logo_photo(knight_logo_candidates, max_width=22, max_height=20)
        if self.knightlogics_logo_photo is not None:
            kl_logo_label.configure(image=self.knightlogics_logo_photo)

        knight_link = tk.Label(
            built_row,
            text="Knight Logics | KnightLogics.com",
            fg="#d3e6ff",
            bg="#121a2b",
            font=("Segoe UI", 9),
            anchor="e",
            cursor="hand2",
        )
        knight_link.pack(side=LEFT)
        knight_link.bind("<Button-1>", lambda _event: webbrowser.open("https://KnightLogics.com"))

        tk.Label(
            built_by,
            text=f"Release: v{APP_VERSION}",
            fg="#9ab6d9",
            bg="#121a2b",
            font=("Segoe UI", 8),
            anchor="e",
        ).pack(anchor="e", pady=(1, 0))

        demo_row = tk.Frame(built_by, bg="#121a2b")
        demo_row.pack(anchor="e", pady=(1, 0))
        demo_link = tk.Label(
            demo_row,
            text="▶ Watch Demo",
            fg="#7df6c7",
            bg="#121a2b",
            font=("Segoe UI", 8, "underline"),
            anchor="e",
            cursor="hand2",
        )
        demo_link.pack(side=LEFT)
        demo_link.bind("<Button-1>", lambda _event: webbrowser.open("https://youtu.be/6Rk3b037s8o"))
        tk.Label(demo_row, text="|", fg="#3a5070", bg="#121a2b", font=("Segoe UI", 8)).pack(side=LEFT, padx=(6, 6))
        self.header_registration_label = tk.Label(
            demo_row,
            textvariable=self.header_registration_var,
            fg="#ff6b6b",
            bg="#121a2b",
            font=("Segoe UI", 8, "underline"),
            anchor="e",
            cursor="hand2",
        )
        self.header_registration_label.pack(side=LEFT)

        self._set_header_registration_state(self._header_email_registered, self.recovery_email_var.get().strip())

        ttk.Separator(parent).pack(fill=X, pady=(4, 0))

    def _build_input_section(self, parent: ttk.Frame) -> None:
        box = ttk.LabelFrame(parent, text="1 · Source", padding=8, style="Card.TLabelframe")
        box.pack(fill=X)

        ttk.Label(
            box,
            text="Load a video or image; PixelForge builds three preview frames before processing.",
            wraplength=520,
            justify=LEFT,
            style="Hint.TLabel",
        ).pack(anchor=W, pady=(0, 4))

        row1 = ttk.Frame(box)
        row1.pack(fill=X, pady=2)
        ttk.Label(row1, text="Input", width=10).pack(side=LEFT)
        ttk.Entry(row1, textvariable=self.input_video_var).pack(side=LEFT, fill=X, expand=True)
        ttk.Button(row1, text="Browse", command=self._pick_input).pack(side=LEFT, padx=(6, 0))

        row2 = ttk.Frame(box)
        row2.pack(fill=X, pady=2)
        ttk.Label(row2, text="Output", width=10).pack(side=LEFT)
        ttk.Entry(row2, textvariable=self.output_video_var).pack(side=LEFT, fill=X, expand=True)
        ttk.Button(row2, text="Browse", command=self._pick_output).pack(side=LEFT, padx=(6, 0))

        delivery_row = ttk.Frame(box)
        delivery_row.pack(fill=X, pady=(4, 0))
        ttk.Label(delivery_row, text="Output size", width=10).pack(side=LEFT)
        target_picker = ttk.Combobox(
            delivery_row,
            textvariable=self.output_target_var,
            values=OUTPUT_TARGETS,
            state="readonly",
            width=14,
        )
        target_picker.pack(side=LEFT)
        target_picker.bind("<<ComboboxSelected>>", lambda _event: self._apply_output_target())
        ttk.Label(delivery_row, text="Frame rate", width=10).pack(side=LEFT, padx=(12, 0))
        frame_rate_picker = ttk.Combobox(
            delivery_row,
            textvariable=self.frame_rate_target_var,
            values=FRAME_RATE_TARGETS,
            state="readonly",
            width=14,
        )
        frame_rate_picker.pack(side=LEFT)
        frame_rate_picker.bind("<<ComboboxSelected>>", lambda _event: self._apply_frame_rate_target())
        ttk.Label(
            box,
            text="Target size is automatic. Keep source motion or create 60 FPS with RIFE.",
            style="Hint.TLabel",
            wraplength=520,
            justify=LEFT,
        ).pack(anchor=W, pady=(4, 0))

    def _build_profile_section(self, parent: ttk.Frame) -> None:
        speed_box = ttk.LabelFrame(parent, text="2 · Speed", padding=8, style="Card.TLabelframe")
        speed_box.pack(fill=X, pady=(6, 0))
        ttk.Label(
            speed_box,
            text=(
                "Balanced = best overall · Max Detail = highest fidelity / slowest · "
                "Fast Preview = quickest test · NVIDIA RTX = fastest compatible SDR"
            ),
            style="Hint.TLabel",
            wraplength=520,
        ).pack(anchor=W, pady=(0, 4))
        speed_row = ttk.Frame(speed_box, style="Panel.TFrame")
        speed_row.pack(fill=X)
        show_nvidia = bool(self.nvidia_hardware.supported)
        speed_columns = 4 if show_nvidia else 3
        for col in range(speed_columns):
            speed_row.columnconfigure(col, weight=1, uniform="speed_profiles")

        fast_btn = ttk.Button(speed_row, text="Fast Preview", command=self._apply_fast_profile, style="Profile.TButton")
        balanced_btn = ttk.Button(speed_row, text="Balanced", command=self._apply_balanced_profile, style="Profile.TButton")
        quality_btn = ttk.Button(speed_row, text="Max Detail", command=self._apply_quality_profile, style="Profile.TButton")
        nvidia_btn = None
        if show_nvidia:
            nvidia_text = "NVIDIA RTX" if self.nvidia_worker is not None else "Setup RTX"
            nvidia_btn = ttk.Button(
                speed_row,
                text=nvidia_text,
                command=self._apply_nvidia_profile,
                style="Profile.TButton",
            )

        fast_btn.grid(row=0, column=0, sticky="ew", padx=(0, 4))
        balanced_btn.grid(row=0, column=1, sticky="ew", padx=4)
        quality_btn.grid(row=0, column=2, sticky="ew", padx=4 if show_nvidia else (4, 0))
        if nvidia_btn is not None:
            nvidia_btn.grid(row=0, column=3, sticky="ew", padx=(4, 0))

        content_box = ttk.LabelFrame(parent, text="3 · Content", padding=8, style="Card.TLabelframe")
        content_box.pack(fill=X, pady=(6, 0))
        ttk.Label(
            content_box,
            text="Match the model stack to what you are enhancing.",
            style="Hint.TLabel",
            wraplength=780,
        ).pack(anchor=W, pady=(0, 4))
        content_row = ttk.Frame(content_box, style="Panel.TFrame")
        content_row.pack(fill=X)
        for col in range(3):
            content_row.columnconfigure(col, weight=1, uniform="content_profiles")

        live_btn = ttk.Button(content_row, text="People / camera", command=self._apply_live_profile, style="Profile.TButton")
        anime_btn = ttk.Button(content_row, text="Anime / game", command=self._apply_anime_profile, style="Profile.TButton")
        restore_btn = ttk.Button(content_row, text="Old / noisy", command=self._apply_restore_profile, style="Profile.TButton")

        live_btn.grid(row=0, column=0, sticky="ew", padx=(0, 4))
        anime_btn.grid(row=0, column=1, sticky="ew", padx=4)
        restore_btn.grid(row=0, column=2, sticky="ew", padx=(4, 0))

        self.speed_profile_buttons = {
            "fast": fast_btn,
            "balanced": balanced_btn,
            "quality": quality_btn,
        }
        if nvidia_btn is not None and self.nvidia_worker is not None:
            self.speed_profile_buttons["nvidia"] = nvidia_btn
        self.nvidia_profile_button = nvidia_btn
        self.upscaling_profile_buttons = {
            "live": live_btn,
            "animation": anime_btn,
            "restore": restore_btn,
        }
        self._set_selected_speed_profile("balanced", apply=False)
        self._set_selected_upscaling_profile("live", apply=False)
        self._apply_combined_profile()

        ttk.Label(
            parent,
            textvariable=self.profile_summary_var,
            style="Hint.TLabel",
            wraplength=520,
            justify=LEFT,
        ).pack(anchor=W, pady=(5, 0))
        ttk.Label(
            parent,
            textvariable=self.profile_guidance_var,
            style="Hint.TLabel",
            wraplength=520,
            justify=LEFT,
        ).pack(anchor=W, pady=(2, 0))
        ttk.Label(
            parent,
            textvariable=self.quality_guard_notice_var,
            style="Hint.TLabel",
            wraplength=520,
            justify=LEFT,
        ).pack(anchor=W, pady=(2, 0))

    def _build_settings_notebook(self, parent: ttk.Frame) -> None:
        header = ttk.Frame(parent, style="Panel.TFrame")
        header.pack(fill=X, pady=(5, 0))
        self.advanced_link_label = tk.Label(
            header,
            text="Advanced options  ·  fine-tune model, color, motion, and encode",
            fg="#7ec8ff",
            bg="#121a2b",
            cursor="hand2",
            font=("Segoe UI", 9, "underline"),
        )
        self.advanced_link_label.pack(anchor=W)
        self.advanced_link_label.bind("<Button-1>", lambda _event: self._open_advanced_options_window())

    def _advanced_var_names(self) -> list[str]:
        return [
            "model_var",
            "scale_var",
            "image_format_var",
            "threads_var",
            "start_time_var",
            "clip_duration_var",
            "denoise_var",
            "enable_color_var",
            "vibrance_var",
            "contrast_var",
            "brightness_var",
            "saturation_var",
            "gamma_var",
            "enable_sharpen_var",
            "cas_strength_var",
            "unsharp1_var",
            "unsharp2_var",
            "enable_interpolation_var",
            "auto_deinterlace_var",
            "protect_high_bit_precision_var",
            "target_fps_var",
            "apply_final_scale_var",
            "preserve_aspect_ratio_var",
            "target_width_var",
            "target_height_var",
            "crf_var",
            "encode_preset_var",
            "video_codec_var",
            "prefer_hardware_encode_var",
            "preserve_media_var",
            "chunk_size_var",
            "resume_job_var",
            "include_audio_var",
            "keep_intermediate_var",
        ]

    def _capture_advanced_settings_snapshot(self) -> dict[str, object]:
        return {name: getattr(self, name).get() for name in self._advanced_var_names()}

    def _restore_advanced_settings_snapshot(self, snapshot: dict[str, object]) -> None:
        for name, value in snapshot.items():
            getattr(self, name).set(value)
        self._sync_display_from_model()
        self._sync_rife_display_from_model()
        self._schedule_auto_estimate()

    def _build_advanced_notebook(self, parent: ttk.Frame) -> ttk.Notebook:
        notebook = ttk.Notebook(parent)
        tab_upscale = ttk.Frame(notebook, padding=10)
        tab_image = ttk.Frame(notebook, padding=10)
        tab_motion = ttk.Frame(notebook, padding=10)
        tab_output = ttk.Frame(notebook, padding=10)

        notebook.add(tab_upscale, text="Upscale")
        notebook.add(tab_image, text="Image")
        notebook.add(tab_motion, text="Motion")
        notebook.add(tab_output, text="Output")

        self._populate_upscale_tab(tab_upscale)
        self._populate_image_tab(tab_image)
        self._populate_motion_tab(tab_motion)
        self._populate_output_tab(tab_output)
        return notebook

    def _open_advanced_options_window(self) -> None:
        if self.advanced_window and self.advanced_window.winfo_exists():
            self.advanced_window.deiconify()
            self.advanced_window.lift()
            self.advanced_window.focus_force()
            return

        self._advanced_window_snapshot = self._capture_advanced_settings_snapshot()
        self._advanced_window_previous_override_state = bool(self.advanced_overrides_active)

        window = tk.Toplevel(self)
        window.title("Advanced Options")
        window.minsize(860, 620)
        window.configure(bg="#0a1220")
        window.transient(self)
        self.advanced_window = window
        self.advanced_visible_var.set(True)

        self.update_idletasks()
        popup_width = 960
        popup_height = 720
        x = self.winfo_rootx() + max(0, (self.winfo_width() - popup_width) // 2)
        y = max(0, self.winfo_rooty() - 20)
        window.geometry(f"{popup_width}x{popup_height}+{x}+{y}")
        window.protocol("WM_DELETE_WINDOW", lambda: self._close_advanced_options_window(apply_changes=False))

        frame = ttk.Frame(window, padding=10, style="Root.TFrame")
        frame.pack(fill=BOTH, expand=True)

        ttk.Label(
            frame,
            text="Fine-tune processing. Drag the sliders for image/encode values. Apply / Save keeps these on top of your selected profiles.",
            style="Hint.TLabel",
            wraplength=900,
            justify=LEFT,
        ).pack(anchor=W, pady=(0, 8))

        notebook = self._build_advanced_notebook(frame)
        notebook.pack(fill=BOTH, expand=True)

        button_row = ttk.Frame(frame, style="Panel.TFrame")
        button_row.pack(fill=X, pady=(10, 0))
        ttk.Button(button_row, text="Close", command=lambda: self._close_advanced_options_window(apply_changes=False)).pack(side=RIGHT)
        ttk.Button(
            button_row,
            text="Apply / Save",
            command=lambda: self._close_advanced_options_window(apply_changes=True),
            style="Accent.TButton",
        ).pack(side=RIGHT, padx=(0, 8))

        window.lift()
        window.focus_force()

    def _close_advanced_options_window(self, apply_changes: bool) -> None:
        if apply_changes:
            self.advanced_overrides_active = True
            self._sync_display_from_model()
            self._schedule_auto_estimate()
        elif self._advanced_window_snapshot is not None:
            self._restore_advanced_settings_snapshot(self._advanced_window_snapshot)
            self.advanced_overrides_active = self._advanced_window_previous_override_state

        self._advanced_window_snapshot = None
        self.advanced_visible_var.set(False)
        if self.advanced_window and self.advanced_window.winfo_exists():
            self.advanced_window.destroy()
        self.advanced_window = None

    def _populate_guide_tab(self, tab: ttk.Frame) -> None:
        ttk.Label(tab, text="Quick Start (Most Users)", style="Card.TLabelframe.Label").pack(anchor=W, pady=(0, 8))
        ttk.Label(
            tab,
            text=(
                "1) Pick Input and Output paths.\n"
                "2) Choose Content type, then Speed (Fast Preview for tests).\n"
                "3) Pick one of the three preview frames on the right.\n"
                "4) Drag the separator to inspect before/after quality.\n"
                "5) When satisfied, use Balanced or Max Detail and Start Processing."
            ),
            justify=LEFT,
            style="Hint.TLabel",
            wraplength=760,
        ).pack(anchor=W, pady=(0, 12))

        ttk.Label(tab, text="What Each Tab Controls", style="Card.TLabelframe.Label").pack(anchor=W, pady=(0, 8))
        ttk.Label(
            tab,
            text=(
                "Upscale: AI model, upscale amount, and clip range for test runs.\n"
                "Image: Denoise, color, and sharpening (slider controls).\n"
                "Motion: Frame interpolation and output FPS (major time cost).\n"
                "Output: Final resolution, compression quality (CRF), encoding speed, and audio."
            ),
            justify=LEFT,
            style="Hint.TLabel",
            wraplength=760,
        ).pack(anchor=W, pady=(0, 12))

        ttk.Label(tab, text="Biggest Time Savers", style="Card.TLabelframe.Label").pack(anchor=W, pady=(0, 8))
        ttk.Label(
            tab,
            text=(
                "- Disable interpolation (or keep FPS at 24/30).\n"
                "- Use Scale 2 or 3 while testing.\n"
                "- Use animevideov3 models for drafts.\n"
                "- Use veryfast/faster encode preset for test exports.\n"
                "- Set Clip duration to 10-30 seconds for trial runs."
            ),
            justify=LEFT,
            style="Hint.TLabel",
            wraplength=760,
        ).pack(anchor=W)

    def _populate_upscale_tab(self, tab: ttk.Frame) -> None:
        ttk.Label(
            tab,
            text="Use Fast Preview first, then increase quality after you confirm results.",
            style="Hint.TLabel",
            wraplength=740,
        ).pack(anchor=W, pady=(0, 8))

        model_row = ttk.Frame(tab)
        model_row.pack(fill=X, pady=2)
        model_row.columnconfigure(0, weight=1)
        model_row.columnconfigure(1, weight=1)
        ttk.Label(model_row, text="AI Upscale Model", anchor="w").grid(row=0, column=0, sticky="ew", padx=(0, 5))
        model_combo = ttk.Combobox(
            model_row,
            textvariable=self.model_display_var,
            values=[
                label for key, label in MODEL_DETAILS
                if key != NVIDIA_MODEL_KEY or self.nvidia_hardware.supported
            ],
            state="readonly",
        )
        model_combo.grid(row=0, column=1, sticky="ew")
        model_combo.bind("<<ComboboxSelected>>", lambda _event: self._sync_model_from_display())

        self._labeled_slider(tab, "Upscale multiplier", self.scale_var, 1, 4, resolution=1, value_format="{:.0f}")
        self._labeled_combo(tab, "Working frame format", self.image_format_var, IMAGE_FORMATS)
        self._labeled_entry(tab, "GPU threads (-j load:proc:save)", self.threads_var)

        ttk.Separator(tab).pack(fill=X, pady=8)
        self._labeled_slider(tab, "Start at (seconds)", self.start_time_var, 0.0, 7200.0, resolution=0.1, value_format="{:.1f}")
        self._labeled_slider(
            tab,
            "Process length (0 = full video)",
            self.clip_duration_var,
            0.0,
            7200.0,
            resolution=0.5,
            value_format="{:.1f}",
        )

    def _populate_image_tab(self, tab: ttk.Frame) -> None:
        ttk.Label(
            tab,
            text="Image cleanup and sharpening. Small changes usually work best.",
            style="Hint.TLabel",
            wraplength=740,
        ).pack(anchor=W, pady=(0, 8))

        self._labeled_slider(tab, "Denoise strength", self.denoise_var, 0.0, 4.0, resolution=0.1, value_format="{:.1f}")
        ttk.Checkbutton(tab, text="Enable color enhancement", variable=self.enable_color_var).pack(anchor=W, pady=(8, 6))

        self._labeled_slider(tab, "Vibrance", self.vibrance_var, 0.0, 1.5, resolution=0.05, value_format="{:.2f}")
        self._labeled_slider(tab, "Contrast", self.contrast_var, 0.5, 2.0, resolution=0.05, value_format="{:.2f}")
        self._labeled_slider(tab, "Brightness", self.brightness_var, -0.3, 0.3, resolution=0.01, value_format="{:.2f}")
        self._labeled_slider(tab, "Saturation", self.saturation_var, 0.5, 2.5, resolution=0.05, value_format="{:.2f}")
        self._labeled_slider(tab, "Gamma", self.gamma_var, 0.5, 2.0, resolution=0.05, value_format="{:.2f}")

        ttk.Separator(tab).pack(fill=X, pady=8)
        ttk.Checkbutton(tab, text="Enable sharpening", variable=self.enable_sharpen_var).pack(anchor=W, pady=(4, 6))
        self._labeled_slider(tab, "CAS strength", self.cas_strength_var, 0.0, 1.5, resolution=0.05, value_format="{:.2f}")
        self._labeled_slider(tab, "Unsharp pass 1", self.unsharp1_var, 0.0, 3.0, resolution=0.05, value_format="{:.2f}")
        self._labeled_slider(tab, "Unsharp pass 2", self.unsharp2_var, 0.0, 3.0, resolution=0.05, value_format="{:.2f}")

    def _populate_motion_tab(self, tab: ttk.Frame) -> None:
        ttk.Label(
            tab,
            text="Motion smoothing is one of the largest processing-time costs.",
            style="Hint.TLabel",
            wraplength=740,
        ).pack(anchor=W, pady=(0, 8))

        ttk.Checkbutton(tab, text="Enable frame interpolation", variable=self.enable_interpolation_var).pack(anchor=W, pady=(4, 4))
        ttk.Checkbutton(
            tab,
            text="Automatically correct interlaced sources (recommended)",
            variable=self.auto_deinterlace_var,
        ).pack(anchor=W, pady=(0, 6))
        self._labeled_combo(tab, "Interpolation engine", self.interp_engine_var, INTERP_ENGINE_OPTIONS)
        rife_row = ttk.Frame(tab)
        rife_row.pack(fill=X, pady=2)
        rife_row.columnconfigure(0, weight=1)
        rife_row.columnconfigure(1, weight=1)
        ttk.Label(rife_row, text="RIFE model", anchor="w").grid(row=0, column=0, sticky="ew", padx=(0, 5))
        rife_combo = ttk.Combobox(
            rife_row,
            textvariable=self.rife_model_display_var,
            values=[label for _k, label in RIFE_MODEL_DETAILS],
            state="readonly",
        )
        rife_combo.grid(row=0, column=1, sticky="ew")
        rife_combo.bind("<<ComboboxSelected>>", lambda _event: self._sync_rife_model_from_display())
        self._labeled_combo(tab, "Final FPS", self.target_fps_var, FPS_OPTIONS)

        tips = ttk.Label(
            tab,
            text=(
                "Major speed reducers:\n"
                "- Interpolation is mainly useful for 24/30 -> 60 FPS\n"
                "- If source FPS is already at/above target FPS, interpolation is auto-skipped\n"
                "- Use Fast Preview when testing"
            ),
            justify=LEFT,
            style="Hint.TLabel",
        )
        tips.pack(anchor=W, pady=(12, 0))

    def _populate_output_tab(self, tab: ttk.Frame) -> None:
        ttk.Label(
            tab,
            text="Output size and encode settings. Lower quality during tests to save time.",
            style="Hint.TLabel",
            wraplength=740,
        ).pack(anchor=W, pady=(0, 8))

        ttk.Checkbutton(tab, text="Apply final scaling", variable=self.apply_final_scale_var).pack(anchor=W, pady=(4, 4))
        ttk.Checkbutton(
            tab,
            text="Preserve source aspect ratio when final scaling (recommended)",
            variable=self.preserve_aspect_ratio_var,
        ).pack(anchor=W, pady=(0, 8))
        self._labeled_slider(tab, "Output width", self.target_width_var, 360, 7680, resolution=2, value_format="{:.0f}")
        self._labeled_slider(tab, "Output height", self.target_height_var, 360, 7680, resolution=2, value_format="{:.0f}")

        ttk.Separator(tab).pack(fill=X, pady=8)
        self._labeled_slider(tab, "Quality (CRF — lower is cleaner)", self.crf_var, 12, 30, resolution=1, value_format="{:.0f}")
        self._labeled_combo(tab, "Encode speed preset", self.encode_preset_var, ENCODE_PRESETS)
        self._labeled_combo(tab, "Video codec", self.video_codec_var, VIDEO_CODEC_OPTIONS)
        ttk.Checkbutton(tab, text="Prefer NVIDIA hardware encoding (NVENC)", variable=self.prefer_hardware_encode_var).pack(anchor=W, pady=(8, 2))
        ttk.Checkbutton(
            tab,
            text="Preserve all compatible audio tracks, subtitles, chapters, attachments, and color metadata",
            variable=self.preserve_media_var,
        ).pack(anchor=W, pady=(2, 2))
        ttk.Checkbutton(
            tab,
            text="Protect HDR/10-bit precision with the FP32 DirectML path (recommended)",
            variable=self.protect_high_bit_precision_var,
        ).pack(anchor=W, pady=(2, 2))
        ttk.Checkbutton(tab, text="Checkpoint and resume interrupted jobs", variable=self.resume_job_var).pack(anchor=W, pady=(2, 2))
        self._labeled_spin(tab, "Upscale batch size (frames)", self.chunk_size_var, 30, 1000)

        ttk.Checkbutton(tab, text="Include source audio", variable=self.include_audio_var).pack(anchor=W, pady=(8, 4))
        ttk.Checkbutton(tab, text="Keep intermediate files", variable=self.keep_intermediate_var).pack(anchor=W)

    def _populate_billing_tab(self, tab: ttk.Frame) -> None:
        ttk.Label(
            tab,
            text=(
                "Credits are managed through Knight Account checkout. "
                "Use Buy Credits on the main screen for the simplest purchase flow."
            ),
            style="Hint.TLabel",
            wraplength=760,
            justify=LEFT,
        ).pack(anchor=W, pady=(0, 8))

        self._labeled_entry(tab, "Billing API Base URL", self.billing_api_base_var)
        self._labeled_entry(tab, "Access Token", self.billing_token_var)

        ttk.Separator(tab).pack(fill=X, pady=8)
        ttk.Label(tab, text="Credit Packages", style="Card.TLabelframe.Label").pack(anchor=W, pady=(0, 6))

        package_row = ttk.Frame(tab)
        package_row.pack(fill=X, pady=(0, 6))
        ttk.Button(package_row, text="Starter 12 · $5", command=lambda: self.checkout_credits_var.set(12)).pack(side=LEFT)
        ttk.Button(package_row, text="Creator 30 · $10", command=lambda: self.checkout_credits_var.set(30)).pack(side=LEFT, padx=6)
        ttk.Button(package_row, text="Studio 72 · $20", command=lambda: self.checkout_credits_var.set(72)).pack(side=LEFT)

        self._labeled_spin(tab, "Credits to purchase", self.checkout_credits_var, 1, 1000)
        self._labeled_entry(tab, "Checkout Session ID", self.checkout_session_var)
        self._labeled_entry(tab, "Last Checkout URL", self.checkout_url_var)

        ttk.Label(tab, textvariable=self.credit_quote_var, style="Hint.TLabel", wraplength=760, justify=LEFT).pack(anchor=W, pady=(8, 0))

        action_row = ttk.Frame(tab)
        action_row.pack(fill=X, pady=(8, 0))
        ttk.Button(action_row, text="Start Checkout", command=self._start_checkout, style="Accent.TButton").pack(side=LEFT)
        ttk.Button(action_row, text="Open Checkout Window", command=self._open_checkout_from_field).pack(side=LEFT, padx=6)
        ttk.Button(action_row, text="Confirm Payment", command=self._confirm_checkout).pack(side=LEFT)
        ttk.Button(action_row, text="Refresh Balance", command=self._refresh_billing_status).pack(side=LEFT, padx=6)
        ttk.Button(action_row, text="Save Billing State", command=self._save_billing_state).pack(side=LEFT, padx=6)

        ttk.Separator(tab).pack(fill=X, pady=8)
        ttk.Label(tab, text="Account Recovery", style="Card.TLabelframe.Label").pack(anchor=W, pady=(0, 6))
        self._labeled_entry(tab, "Recovery Email", self.recovery_email_var)
        recovery_row = ttk.Frame(tab)
        recovery_row.pack(fill=X, pady=(0, 4))
        ttk.Button(recovery_row, text="Link Email To This Account", command=self._link_email_to_current_token).pack(side=LEFT)
        ttk.Button(recovery_row, text="Send Access Code By Email", command=self._recover_access_code_by_email).pack(side=LEFT, padx=6)
        ttk.Button(recovery_row, text="Have an Access Code?", command=self._open_access_code_dialog).pack(side=LEFT)

        ttk.Separator(tab).pack(fill=X, pady=8)
        ttk.Label(tab, text="Credit Codes", style="Card.TLabelframe.Label").pack(anchor=W, pady=(0, 6))
        self._labeled_entry(tab, "Redeem Credit Code", self.credit_code_var)
        code_row = ttk.Frame(tab)
        code_row.pack(fill=X, pady=(0, 4))
        ttk.Button(code_row, text="Redeem Code", command=self._redeem_credit_code).pack(side=LEFT)
        ttk.Button(code_row, text="Create/Update Test Code", command=self._upsert_test_credit_code).pack(side=LEFT, padx=6)
        ttk.Button(code_row, text="Disable Test Code", command=self._disable_test_credit_code).pack(side=LEFT)
        self._labeled_entry(tab, "Test Code Name", self.admin_code_var)
        self._labeled_spin(tab, "Test Code Credits", self.admin_code_credits_var, 1, 1000)
        ttk.Button(tab, text="Reset Current Account Paid Credits To 0", command=self._reset_current_paid_credits).pack(anchor=W, pady=(6, 0))

        ttk.Label(tab, textvariable=self.billing_status_var, style="Hint.TLabel", wraplength=760, justify=LEFT).pack(
            anchor=W, pady=(10, 0)
        )

    def _build_action_section(self, parent: ttk.Frame) -> None:
        box = ttk.LabelFrame(parent, text="4 · Run", padding=8, style="Card.TLabelframe")
        box.pack(side="bottom", fill=X, pady=(6, 0))
        self.run_section = box

        self.progress_container = ttk.Frame(box, style="Panel.TFrame")
        self.progress_container.pack(fill=X, pady=(0, 6))

        progress_header = ttk.Frame(self.progress_container, style="Panel.TFrame")
        progress_header.pack(fill=X, pady=(0, 4))
        ttk.Label(progress_header, textvariable=self.progress_stage_label_var, style="Hint.TLabel").pack(side=LEFT)
        ttk.Label(progress_header, textvariable=self.total_progress_label_var, style="Hint.TLabel").pack(side=RIGHT)

        self.total_progress_bar = ttk.Progressbar(
            self.progress_container,
            variable=self.total_progress_var,
            maximum=100,
            mode="determinate",
            style="Total.Horizontal.TProgressbar",
        )
        self.total_progress_bar.pack(fill=X)
        ttk.Label(self.progress_container, textvariable=self.progress_overall_label_var, style="Hint.TLabel").pack(anchor=W, pady=(4, 0))
        self.progress_container.pack_forget()

        button_row = ttk.Frame(box)
        button_row.pack(fill=X)
        start_stack = ttk.Frame(button_row, style="Panel.TFrame")
        start_stack.pack(side=LEFT)
        self.start_processing_button = ttk.Button(start_stack, text="Start Processing", command=self._start_processing, style="Accent.TButton")
        self.start_processing_button.pack(anchor=W)
        ttk.Label(start_stack, textvariable=self.start_button_credit_var, style="Hint.TLabel", justify="center").pack(anchor="center", pady=(2, 0))

        self.stop_button = ttk.Button(button_row, text="Stop", command=self._stop_processing, style="Danger.TButton")

        button_row.columnconfigure(0, weight=0)
        button_row.columnconfigure(1, weight=0)
        button_row.columnconfigure(2, weight=1)
        button_row.columnconfigure(3, weight=0)

        start_stack.pack_forget()
        start_stack.grid(row=0, column=0, sticky="nw")

        self.stop_button.grid(row=0, column=1, sticky="nw", padx=(20, 0))
        self.stop_button.grid_remove()

        balance_stack = ttk.Frame(button_row, style="Panel.TFrame")
        balance_stack.grid(row=0, column=2, sticky="n", padx=(18, 18))
        ttk.Label(balance_stack, text="Current Balance", style="Hint.TLabel", justify="center").pack(anchor="center")
        tk.Label(
            balance_stack,
            textvariable=self.available_credits_var,
            fg="#7df6c7",
            bg="#121a2b",
            font=("Segoe UI", 13, "bold"),
            justify="center",
            width=12,
            anchor="center",
        ).pack(anchor="center", pady=(2, 0))

        right_actions = ttk.Frame(button_row, style="Panel.TFrame")
        right_actions.grid(row=0, column=3, sticky="ne")
        self.buy_credits_button = ttk.Button(right_actions, text="Buy Credits", command=self._open_billing_window, width=16)
        self.buy_credits_button.pack(anchor="center")

        self.restore_account_link_label = tk.Label(
            right_actions,
            text="Access Codes",
            fg="#6de1ff",
            bg="#121a2b",
            cursor="hand2",
            font=("Segoe UI", 10, "underline"),
        )
        self.restore_account_link_label.pack(anchor="center", pady=(2, 0))
        self.restore_account_link_label.bind("<Button-1>", lambda _event: self._toggle_restore_code_panel())

        self.restore_code_panel = ttk.Frame(box, style="Panel.TFrame")
        restore_row = ttk.Frame(self.restore_code_panel, style="Panel.TFrame")
        restore_row.pack(fill=X, pady=(8, 0))
        ttk.Label(restore_row, text="Access / Offer Code", width=18).pack(side=LEFT)
        ttk.Entry(restore_row, textvariable=self.access_code_input_var).pack(side=LEFT, fill=X, expand=True)
        ttk.Button(restore_row, text="Apply", command=self._apply_restore_or_offer_code, style="Accent.TButton").pack(side=LEFT, padx=(6, 0))
        ttk.Button(restore_row, text="Hide", command=self._toggle_restore_code_panel).pack(side=LEFT, padx=(6, 0))

        ttk.Label(
            self.restore_code_panel,
            text="Use your access code to restore your account, or enter a promo/special-offer code to redeem credits.",
            style="Hint.TLabel",
            wraplength=790,
            justify=LEFT,
        ).pack(anchor=W, pady=(6, 0))
        if not self._is_dev_bypass_enabled():
            self.restore_account_link_label.pack_forget()

    def _toggle_restore_code_panel(self) -> None:
        is_visible = bool(self.restore_code_panel.winfo_manager())
        if is_visible:
            self.restore_code_panel.pack_forget()
            self.restore_account_link_label.configure(text="Access Codes")
        else:
            self.restore_code_panel.pack(fill=X, pady=(8, 0))
            self.restore_account_link_label.configure(text="Hide Access Codes")
        self._fit_window_to_content()

    def _set_estimate_visibility(self, has_input: bool) -> None:
        """Show/hide footer based on whether a video is loaded."""
        if has_input:
            # Show footer with actual data
            if not self.footer_frame.winfo_manager():
                self.footer_frame.pack(fill=X, side="bottom")
            self.after_idle(self._fit_window_to_content)
        else:
            # Hide footer when no video selected
            if self.footer_frame.winfo_manager():
                self.footer_frame.pack_forget()
            self.estimate_summary_var.set("")
            self.estimate_source_var.set("")
            self.estimate_spec_var.set("")
            self.estimate_stage_var.set("")
            self.after_idle(self._fit_window_to_content)

    def _start_system_detection(self) -> None:
        if self._system_detection_started:
            return
        self._system_detection_started = True
        threading.Thread(target=self._detect_system_profile_worker, daemon=True).start()

    def _detect_system_profile_worker(self) -> None:
        try:
            cpu_threads = max(1, int(os.cpu_count() or 1))
            cpu_name = self._detect_cpu_name()
            ram_gb = self._detect_ram_gb()
            gpu_name = self._detect_primary_gpu_name()

            if cpu_threads <= 4:
                cpu_factor = 1.32
            elif cpu_threads <= 8:
                cpu_factor = 1.12
            elif cpu_threads <= 12:
                cpu_factor = 0.98
            else:
                cpu_factor = 0.88

            if ram_gb <= 8:
                ram_factor = 1.20
            elif ram_gb <= 16:
                ram_factor = 1.08
            elif ram_gb <= 32:
                ram_factor = 0.96
            else:
                ram_factor = 0.90

            gpu_factor = 1.12
            gpu_text = (gpu_name or "Unknown GPU").lower()
            if "rtx 40" in gpu_text or "rtx 50" in gpu_text:
                gpu_factor = 0.68
            elif "rtx" in gpu_text:
                gpu_factor = 0.78
            elif "gtx 16" in gpu_text or "gtx 10" in gpu_text:
                gpu_factor = 0.90
            elif "radeon" in gpu_text or "rx " in gpu_text:
                gpu_factor = 0.86
            elif "arc" in gpu_text:
                gpu_factor = 0.90
            elif "iris" in gpu_text or "uhd" in gpu_text or "intel" in gpu_text:
                gpu_factor = 1.10

            factor = max(0.60, min(1.80, cpu_factor * ram_factor * gpu_factor))
            unknown_parts = sum(1 for value in (cpu_name, gpu_name) if "unknown" in (value or "").lower())
            if unknown_parts == 0:
                reliability = "high-confidence"
            elif unknown_parts == 1:
                reliability = "partial-confidence"
            else:
                reliability = "low-confidence"

            note = (
                f"System detected ({reliability}): CPU {cpu_name} ({cpu_threads} threads), "
                f"RAM {ram_gb}GB, GPU {gpu_name}"
            )
            self._system_profile_cache = {
                "factor": factor,
                "note": note,
            }
            self.log_queue.put(f"[INFO] {note}")
            self.after(0, lambda: self._estimate_time(silent=True))
        except Exception as exc:
            self._system_profile_cache = {
                "factor": 1.0,
                "note": f"System detection fallback: {exc}",
            }
            self.log_queue.put(f"[WARN] System detection fallback used: {exc}")

    def _set_total_progress(self, percent: float, *, allow_decrease: bool = False) -> None:
        clamped = max(0.0, min(100.0, float(percent)))
        if not allow_decrease:
            clamped = max(self._overall_progress_max, clamped)
        self._overall_progress_max = clamped
        self.progress_overall_label_var.set(f"Overall {int(round(clamped))}%")

    def _reset_progress_state(self) -> None:
        self._progress_stage_total = 6
        self._progress_current_stage = 0
        self._overall_progress_max = 0.0
        self._set_stage_progress_display(0, 6, 0.0, "")
        self._set_total_progress(0.0, allow_decrease=True)

    def _estimate_overall_from_stage(self, stage_index: int, stage_total: int, stage_percent: float) -> float | None:
        if stage_total <= 0:
            return None
        if not self._active_stage_pred_seconds:
            return None

        clamped_stage = max(0, min(int(stage_index), stage_total))
        clamped_pct = max(0.0, min(100.0, float(stage_percent)))

        total_seconds = sum(max(0.0, float(self._active_stage_pred_seconds.get(i, 0.0))) for i in range(1, stage_total + 1))
        if total_seconds <= 0.0:
            return None

        completed_seconds = 0.0
        for i in range(1, clamped_stage):
            completed_seconds += max(0.0, float(self._active_stage_pred_seconds.get(i, 0.0)))

        current_seconds = max(0.0, float(self._active_stage_pred_seconds.get(clamped_stage, 0.0)))
        completed_seconds += current_seconds * (clamped_pct / 100.0)
        return max(0.0, min(100.0, (completed_seconds / total_seconds) * 100.0))

    def _set_stage_progress_display(self, stage_index: int, stage_total: int, stage_percent: float, stage_name: str) -> None:
        total = max(1, int(stage_total))
        index = max(0, min(int(stage_index), total))
        clamped = max(0.0, min(100.0, float(stage_percent)))
        label = f"Stage {index}/{total}"
        if stage_name:
            label = f"{label}: {stage_name}"
        self.progress_stage_label_var.set(label)
        self.total_progress_var.set(clamped)
        self.total_progress_label_var.set(f"{int(round(clamped))}%")

    def _set_progress_visible(self, visible: bool) -> None:
        is_visible = bool(self.progress_container.winfo_manager())
        if visible and not is_visible:
            self.progress_container.pack(fill=X, pady=(0, 10), before=self.start_processing_button.master.master)
        elif not visible and is_visible:
            self.progress_container.pack_forget()

    def _handle_progress_message(self, message: str) -> bool:
        if not message.startswith("[PROGRESS]"):
            return False
        payload = message[len("[PROGRESS]") :].strip()
        try:
            total_percent: float | None = None
            stage_index = self._progress_current_stage
            stage_total = self._progress_stage_total
            stage_percent = float(self.total_progress_var.get())
            stage_name = ""

            if "=" not in payload:
                total_percent = float(payload.split("|", 1)[0].strip())
            else:
                parts = [part.strip() for part in payload.split("|") if part.strip()]
                values: dict[str, str] = {}
                for part in parts:
                    if "=" in part:
                        key, value = part.split("=", 1)
                        values[key.strip().lower()] = value.strip()

                if "total" in values:
                    total_percent = float(values["total"])
                if "stage" in values and "/" in values["stage"]:
                    left, right = values["stage"].split("/", 1)
                    stage_index = max(0, int(left.strip() or "0"))
                    stage_total = max(1, int(right.strip() or "1"))
                if "stage_pct" in values:
                    stage_percent = float(values["stage_pct"])
                if "stage_name" in values:
                    stage_name = values["stage_name"]

            if total_percent is not None:
                computed_overall = self._estimate_overall_from_stage(stage_index, stage_total, stage_percent)
                if computed_overall is not None:
                    self._set_total_progress(computed_overall)
                else:
                    self._set_total_progress(total_percent)
            self._progress_current_stage = stage_index
            self._progress_stage_total = stage_total
            self._set_stage_progress_display(stage_index, stage_total, stage_percent, stage_name)
        except Exception:
            return True
        return True

    def _update_progress_from_log_fallback(self, message: str) -> None:
        stage_match = re.search(r"\[(\d+)\s*/\s*(\d+)\]", message)
        if stage_match:
            self._progress_current_stage = max(1, int(stage_match.group(1)))
            self._progress_stage_total = max(1, int(stage_match.group(2)))
            if float(self.total_progress_var.get()) <= 0.1:
                self._set_stage_progress_display(self._progress_current_stage, self._progress_stage_total, 0.0, "")
            computed = self._estimate_overall_from_stage(self._progress_current_stage, self._progress_stage_total, 0.0)
            base = computed if computed is not None else ((self._progress_current_stage - 1) / self._progress_stage_total) * 100.0
            self._set_total_progress(base)
            return

        lowered = message.lower()
        if "completed in" in lowered and self._progress_current_stage > 0:
            elapsed_match = re.search(r"completed in\s+([0-9]+(?:\.[0-9]+)?)s", lowered)
            if elapsed_match:
                try:
                    self._record_stage_timing_sample(self._progress_current_stage, float(elapsed_match.group(1)))
                except Exception:
                    pass
            computed = self._estimate_overall_from_stage(self._progress_current_stage, self._progress_stage_total, 100.0)
            completed_pct = computed if computed is not None else (self._progress_current_stage / self._progress_stage_total) * 100.0
            self._set_stage_progress_display(self._progress_current_stage, self._progress_stage_total, 100.0, "")
            self._set_total_progress(completed_pct)
            return

        if "processing completed successfully" in lowered:
            self._set_total_progress(100.0)
        elif "processing canceled by user" in lowered or "stop requested by user" in lowered:
            self._set_total_progress(0.0, allow_decrease=True)

    def _set_processing_controls_active(self, is_active: bool) -> None:
        if is_active:
            self.stop_button.grid()
        else:
            self.stop_button.grid_remove()

    def _load_stage_timing_profile(self) -> dict[str, dict[str, float | int]]:
        default = {
            "multipliers": {str(i): 1.0 for i in range(1, 7)},
            "counts": {str(i): 0 for i in range(1, 7)},
        }
        try:
            if not self.stage_timing_profile_file.exists():
                return default
            payload = json.loads(self.stage_timing_profile_file.read_text(encoding="utf-8"))
            multipliers = payload.get("multipliers", {})
            counts = payload.get("counts", {})
            for i in range(1, 7):
                key = str(i)
                value = float(multipliers.get(key, 1.0))
                default["multipliers"][key] = max(0.40, min(2.50, value))
                default["counts"][key] = max(0, int(counts.get(key, 0)))
            return default
        except Exception:
            return default

    def _save_stage_timing_profile(self) -> None:
        payload = {
            "multipliers": self.stage_timing_profile.get("multipliers", {}),
            "counts": self.stage_timing_profile.get("counts", {}),
            "updated_at": datetime.now().isoformat(timespec="seconds"),
        }
        try:
            self.stage_timing_profile_file.write_text(json.dumps(payload, indent=2), encoding="utf-8")
        except Exception:
            pass

    def _record_stage_timing_sample(self, stage_index: int, actual_seconds: float) -> None:
        key = str(max(1, min(6, int(stage_index))))
        predicted = float(self._active_stage_pred_seconds.get(int(stage_index), 0.0))
        if predicted <= 0.2:
            return
        ratio = max(0.40, min(2.50, float(actual_seconds) / predicted))
        multipliers = self.stage_timing_profile.setdefault("multipliers", {str(i): 1.0 for i in range(1, 7)})
        counts = self.stage_timing_profile.setdefault("counts", {str(i): 0 for i in range(1, 7)})
        old = float(multipliers.get(key, 1.0))
        count = int(counts.get(key, 0))
        alpha = 0.35 if count < 4 else 0.22 if count < 12 else 0.14
        multipliers[key] = max(0.40, min(2.50, (old * (1.0 - alpha)) + (ratio * alpha)))
        counts[key] = count + 1
        self._save_stage_timing_profile()

    @staticmethod
    def _format_eta(seconds: float) -> str:
        total = max(0, int(round(seconds)))
        mins, secs = divmod(total, 60)
        if mins > 0:
            return f"{mins}m {secs:02d}s"
        return f"{secs}s"

    def _estimate_stage_seconds(
        self,
        settings: PipelineSettings,
        fps: float,
        effective_duration: float,
        frame_count: int,
        source_width: int,
        source_height: int,
    ) -> dict[int, float]:
        system_factor, _ = self._get_system_performance_hint()
        frames = max(1, int(frame_count))
        duration = max(0.1, float(effective_duration))
        fps_safe = max(1.0, float(fps))
        input_megapixels = max(0.10, (max(1, int(source_width)) * max(1, int(source_height))) / 1_000_000.0)

        model_factor = {
            "realesr-animevideov3-x2": 0.70,
            "realesr-animevideov3-x3": 0.86,
            "realesr-animevideov3-x4": 1.05,
            "realesrgan-x4plus-anime": 1.18,
            "realesrgan-x4plus": 1.32,
            "realsr-df2k":             1.60,
            "realsr-df2k-jpeg":        1.65,
            "waifu2x-anime-noise1":    0.85,
            "waifu2x-anime-noise3":    0.90,
            "waifu2x-cunet-noise1":    1.75,
            "waifu2x-cunet-noise3":    1.90,
            **ENGINE_COST_FACTORS,
        }.get(settings.model, 1.0)
        scale_factor = 0.78 if settings.scale <= 2 else 0.94 if settings.scale == 3 else 1.10
        format_factor = 1.08 if settings.image_format == "png" else 0.92
        pre_filter_factor = 1.0 + (0.16 if settings.enable_color else 0.0) + min(0.22, max(0.0, settings.denoise) * 0.11)
        post_factor = 1.0 + (0.22 if settings.enable_sharpen else 0.0) + (0.26 if settings.apply_final_scale else 0.0)
        encode_factor = {
            "ultrafast": 0.58,
            "superfast": 0.68,
            "veryfast": 0.80,
            "faster": 0.92,
            "fast": 1.00,
            "medium": 1.16,
            "slow": 1.34,
        }.get(settings.encode_preset, 1.0)

        fps_ratio = max(1.0, float(settings.target_fps) / fps_safe)
        threads_bonus = 1.0
        try:
            parts = [max(1, int(p)) for p in settings.threads.split(":") if p.strip()]
            threads_bonus = max(0.75, min(1.20, 1.10 - (0.02 * sum(parts))))
        except Exception:
            threads_bonus = 1.0

        # Stage 2 scales strongly with source resolution and dominates total runtime.
        resolution_factor = max(0.55, min(6.00, (input_megapixels / 2.0) ** 0.92))
        stage2_seconds_per_frame = 0.60 * resolution_factor
        stage2_format_factor = 1.08 if settings.image_format == "png" else 0.96

        s1 = frames * 0.0019 * format_factor * pre_filter_factor * max(0.86, system_factor * 0.95)
        s2 = (
            frames
            * stage2_seconds_per_frame
            * model_factor
            * scale_factor
            * stage2_format_factor
            * system_factor
            * threads_bonus
        )
        s3 = (frames * 0.0034 * post_factor * max(0.86, system_factor * 0.92)) if (settings.enable_sharpen or settings.apply_final_scale) else 0.8
        s4 = duration * (0.24 * encode_factor + 0.08) * max(0.82, system_factor * 0.90)
        interpolation_needed = settings.enable_interpolation and (float(settings.target_fps) > (fps_safe + 0.5))
        s5 = (duration * (0.30 + (0.62 * (fps_ratio - 1.0))) * max(0.86, system_factor * 0.95)) if interpolation_needed else 0.8
        s6 = (duration * (0.11 if settings.include_audio else 0.04) + 1.0) * max(0.84, system_factor * 0.90)

        stage_map = {
            1: max(0.5, s1),
            2: max(1.0, s2),
            3: max(0.5, s3),
            4: max(0.8, s4),
            5: max(0.5, s5),
            6: max(0.5, s6),
        }

        multipliers = self.stage_timing_profile.get("multipliers", {})
        for index in range(1, 7):
            key = str(index)
            mult = max(0.40, min(2.50, float(multipliers.get(key, 1.0))))
            stage_map[index] *= mult

        return stage_map

    def _apply_restore_or_offer_code(self) -> None:
        if not self._is_dev_bypass_enabled():
            messagebox.showinfo(
                "Account Access",
                "Production credits are now linked through secure checkout. Legacy local access and offer codes are disabled.",
            )
            return
        code = self.access_code_input_var.get().strip()
        if not code:
            messagebox.showwarning("Code Required", "Enter an access code or offer code first.")
            return

        normalized_offer = " ".join(code.upper().split())
        if normalized_offer == "I AM ATOMIC":
            token = self.billing_token_var.get().strip()
            if not token or not is_valid_paid_access_token(token):
                token = self._generate_billing_token()
                self.billing_token_var.set(token)
                self._ensure_free_trial_for_token(token)
            new_balance = self.billing_store.add_credits(token, 100, source="atomic_offer_phrase")
            self._save_billing_state()
            self._refresh_billing_status(silent=True)
            self.billing_status_var.set(f"Special offer applied: +100 credits. Balance: {new_balance}.")
            self.log_queue.put(f"[INFO] Special offer phrase accepted. +100 credits. Balance: {new_balance}.")
            return

        if is_valid_paid_access_token(code):
            self._apply_access_code(code)
            return

        token = self.billing_token_var.get().strip()
        if not token or not is_valid_paid_access_token(token):
            token = self._generate_billing_token()
            self.billing_token_var.set(token)
        self.credit_code_var.set(code)
        self._redeem_credit_code()

    def _build_compare_panel(self, parent: ttk.Frame) -> None:
        box = ttk.LabelFrame(parent, text="Before / After Preview", padding=8, style="Card.TLabelframe")
        box.pack(fill=BOTH, expand=True, pady=(0, 6))

        # Controls first so they stay visible (never clipped under a tall canvas).
        controls = ttk.Frame(box, style="Panel.TFrame")
        controls.pack(side="bottom", fill=X, pady=(5, 0))

        frame_row = ttk.Frame(controls, style="Panel.TFrame")
        frame_row.pack(fill=X, pady=(0, 2))
        ttk.Label(frame_row, text="Video frame", style="Section.TLabel").pack(side=LEFT)
        ttk.Label(frame_row, textvariable=self.compare_frame_label_var, style="Value.TLabel").pack(side=RIGHT)

        jump_row = ttk.Frame(controls, style="Panel.TFrame")
        jump_row.pack(fill=X, pady=(0, 2))
        for col, pct in enumerate(self.filmstrip_pcts):
            jump_row.columnconfigure(col, weight=1, uniform="frame_jump")
            button = ttk.Button(
                jump_row,
                text=f"Sample {col + 1}\nLoading…",
                style="Profile.TButton",
                command=lambda p=pct: self._select_filmstrip_pct(p, regenerate=True),
                compound="top",
            )
            button.grid(row=0, column=col, sticky="ew", padx=(0 if col == 0 else 4, 0))
            self.filmstrip_buttons.append(button)

        preview_row = ttk.Frame(controls, style="Panel.TFrame")
        preview_row.pack(fill=X, pady=(2, 0))
        ttk.Label(preview_row, text="Preview area", style="Hint.TLabel").pack(side=LEFT)
        crop_picker = ttk.Combobox(
            preview_row,
            textvariable=self.preview_crop_mode_var,
            values=("Detail crop (fast)", "Full frame"),
            state="readonly",
            width=20,
        )
        crop_picker.pack(side=LEFT, padx=(7, 8))
        crop_picker.bind("<<ComboboxSelected>>", lambda _event: self._preview_crop_changed())
        ttk.Progressbar(
            preview_row,
            variable=self.preview_progress_var,
            maximum=100,
            style="Total.Horizontal.TProgressbar",
        ).pack(side=LEFT, fill=X, expand=True, padx=(0, 8))
        self.preview_cancel_button = ttk.Button(
            preview_row,
            text="Cancel preview",
            command=self._cancel_preview,
            style="Danger.TButton",
            state=tk.DISABLED,
        )
        self.preview_cancel_button.pack(side=RIGHT)
        ttk.Label(controls, textvariable=self.preview_status_var, style="Hint.TLabel").pack(anchor=W, pady=(2, 0))

        top_copy = ttk.Frame(box, style="Panel.TFrame")
        top_copy.pack(fill=X, pady=(0, 4))
        ttk.Label(
            top_copy,
            text="Pick one of the three frames. In Detail crop mode, click the source preview to center the crop; drag the cyan line after generation to compare.",
            style="Hint.TLabel",
            wraplength=560,
        ).pack(anchor=W)

        self.compare_honesty_var = tk.StringVar(
            value="Still preview of 1 sampled frame — not the full video."
        )
        ttk.Label(
            top_copy,
            textvariable=self.compare_honesty_var,
            style="Hint.TLabel",
            wraplength=560,
        ).pack(anchor=W, pady=(2, 0))

        canvas_frame = ttk.Frame(box, style="Panel.TFrame")
        canvas_frame.pack(fill=BOTH, expand=True)
        self.compare_canvas = tk.Canvas(
            canvas_frame,
            width=520,
            height=260,
            bg="#090f1b",
            highlightthickness=1,
            highlightbackground="#355c93",
        )
        self.compare_canvas.pack(fill=BOTH, expand=True)
        self.compare_canvas.bind("<Configure>", lambda _event: self._redraw_compare_canvas())
        self.compare_canvas.bind("<Double-Button-1>", lambda _event: self._open_large_compare_window())
        self.compare_canvas.bind("<Button-1>", lambda event: self._on_compare_mouse_press(event))
        self.compare_canvas.bind("<B1-Motion>", lambda event: self._on_compare_mouse_drag(event))
        self.compare_canvas.bind("<ButtonRelease-1>", lambda event: self._on_compare_mouse_release(event))
        self.compare_canvas.bind("<Motion>", lambda event: self._on_compare_mouse_motion(event))
        self.compare_canvas.bind("<Leave>", lambda _event: self._on_compare_mouse_leave())
        self.compare_canvas.create_text(
            260,
            150,
            text="Load a video to preview three sample frames.",
            fill="#86a6d8",
            font=("Segoe UI", 11),
            tags=("placeholder",),
        )
        self._update_compare_frame_label()

    def _jump_compare_frame_pct(self, pct: float) -> None:
        self._select_filmstrip_pct(pct)

    def _post_render_feedback(self, output_path: Path | None) -> None:
        if output_path is not None and output_path.exists():
            try:
                os.startfile(str(output_path.parent))  # type: ignore[attr-defined]
            except Exception:
                pass
        better = messagebox.askyesno(
            "Was this better?",
            "Did the enhanced output look better than the original?\n\n"
            "Yes helps us keep defaults trusted. No flags the run for preset review.",
        )
        self._record_telemetry_event_async(
            "render_quality_feedback",
            {
                "better": bool(better),
                "content": getattr(self, "selected_upscaling_profile", ""),
                "speed": getattr(self, "selected_speed_profile", ""),
            },
        )

    def _build_log_panel(self, parent: ttk.Frame) -> None:
        box = ttk.LabelFrame(parent, text="Processing Log", padding=6, style="Card.TLabelframe")
        box.pack(fill=X)
        self.log_section = box
        self.log_text = tk.Text(
            box,
            width=48,
            height=5,
            wrap="word",
            bg="#08101d",
            fg="#cde3ff",
            insertbackground="#cde3ff",
            relief="flat",
        )
        self.log_text.tag_configure("info", foreground="#cde3ff")
        self.log_text.tag_configure("warn", foreground="#ffd27a")
        self.log_text.tag_configure("error", foreground="#ff8f8f")
        self.log_text.tag_configure("hint", foreground="#9cf6ca")
        self.log_text.tag_configure("debug", foreground="#9db6d8")
        scrollbar = ttk.Scrollbar(box, command=self.log_text.yview)
        self.log_text.configure(yscrollcommand=scrollbar.set)
        self.log_text.pack(side=LEFT, fill=BOTH, expand=True)
        scrollbar.pack(side=RIGHT, fill=Y)

    def _build_footer(self, parent: tk.Widget) -> None:
        """Build a professional footer bar spanning the entire window width (initially hidden)."""
        # Main footer container
        self.footer_frame = tk.Frame(parent, bg="#0a1220")
        self.footer_frame.pack(fill=X, side="bottom")
        
        # Separator line
        separator = tk.Frame(self.footer_frame, bg="#1a3a52", height=1)
        separator.pack(fill=X)
        
        # Content area with fixed padding
        content = tk.Frame(self.footer_frame, bg="#0a1220")
        content.pack(fill=X, padx=8, pady=3)
        content.grid_columnconfigure(0, minsize=72)
        content.grid_columnconfigure(1, weight=1)
        
        # Row 1: ETA + Source
        tk.Label(content, text="ETA:", fg="#7df6c7", bg="#0a1220", font=("Segoe UI", 9, "bold"), anchor="w").grid(row=0, column=0, sticky="w")
        row1_value = tk.Frame(content, bg="#0a1220")
        row1_value.grid(row=0, column=1, sticky="ew", pady=(0, 1))
        tk.Label(row1_value, textvariable=self.estimate_summary_var, fg="#aaaaaa", bg="#0a1220", font=("Segoe UI", 9), anchor="w").pack(side=LEFT)
        tk.Label(row1_value, text="Source:", fg="#7df6c7", bg="#0a1220", font=("Segoe UI", 9, "bold"), anchor="w").pack(side=LEFT, padx=(36, 10))
        self.footer_source_value = tk.Label(row1_value, textvariable=self.estimate_source_var, fg="#aaaaaa", bg="#0a1220", font=("Segoe UI", 9), anchor="w")
        self.footer_source_value.pack(side=LEFT)

        # Row 2: System
        tk.Label(content, text="System:", fg="#7df6c7", bg="#0a1220", font=("Segoe UI", 9, "bold"), anchor="w").grid(row=1, column=0, sticky="nw")
        self.footer_system_value = tk.Label(content, textvariable=self.estimate_spec_var, fg="#aaaaaa", bg="#0a1220", font=("Segoe UI", 9), wraplength=1000, justify=LEFT, anchor="w")
        self.footer_system_value.grid(row=1, column=1, sticky="ew", pady=(1, 0))

        # Row 3: Stages
        tk.Label(content, text="Stages:", fg="#7df6c7", bg="#0a1220", font=("Segoe UI", 8, "bold"), anchor="w").grid(row=2, column=0, sticky="nw")
        self.footer_stages_value = tk.Label(content, textvariable=self.estimate_stage_var, fg="#999999", bg="#0a1220", font=("Segoe UI", 8), wraplength=1000, justify=LEFT, anchor="w")
        self.footer_stages_value.grid(row=2, column=1, sticky="ew", pady=(1, 0))
        
        # Start hidden - show only when video is loaded
        self.footer_frame.pack_forget()

    @staticmethod
    def _labeled_entry(parent: ttk.Frame, label: str, variable: tk.Variable) -> None:
        row = ttk.Frame(parent)
        row.pack(fill=X, pady=2)
        row.columnconfigure(0, weight=1)
        row.columnconfigure(1, weight=1)
        ttk.Label(row, text=label, anchor="w").grid(row=0, column=0, sticky="ew", padx=(0, 5))
        ttk.Entry(row, textvariable=variable).grid(row=0, column=1, sticky="ew")

    @staticmethod
    def _labeled_combo(parent: ttk.Frame, label: str, variable: tk.Variable, values: list | tuple) -> None:
        row = ttk.Frame(parent)
        row.pack(fill=X, pady=2)
        row.columnconfigure(0, weight=1)
        row.columnconfigure(1, weight=1)
        ttk.Label(row, text=label, anchor="w").grid(row=0, column=0, sticky="ew", padx=(0, 5))
        ttk.Combobox(row, textvariable=variable, values=list(values), state="readonly").grid(row=0, column=1, sticky="ew")

    @staticmethod
    def _labeled_spin(parent: ttk.Frame, label: str, variable: tk.Variable, minimum: int, maximum: int) -> None:
        row = ttk.Frame(parent)
        row.pack(fill=X, pady=2)
        row.columnconfigure(0, weight=1)
        row.columnconfigure(1, weight=1)
        ttk.Label(row, text=label, anchor="w").grid(row=0, column=0, sticky="ew", padx=(0, 5))
        ttk.Spinbox(row, textvariable=variable, from_=minimum, to=maximum, increment=1).grid(row=0, column=1, sticky="ew")

    @staticmethod
    def _labeled_spin_float(
        parent: ttk.Frame,
        label: str,
        variable: tk.Variable,
        minimum: float,
        maximum: float,
        step: float,
    ) -> None:
        row = ttk.Frame(parent)
        row.pack(fill=X, pady=2)
        row.columnconfigure(0, weight=1)
        row.columnconfigure(1, weight=1)
        ttk.Label(row, text=label, anchor="w").grid(row=0, column=0, sticky="ew", padx=(0, 5))
        ttk.Spinbox(row, textvariable=variable, from_=minimum, to=maximum, increment=step).grid(row=0, column=1, sticky="ew")

    def _labeled_slider(
        self,
        parent: ttk.Frame,
        label: str,
        variable: tk.Variable,
        minimum: float,
        maximum: float,
        resolution: float = 0.05,
        value_format: str = "{:.2f}",
        on_change: Callable[[float], None] | None = None,
        display_formatter: Callable[[float], str] | None = None,
    ) -> None:
        row = ttk.Frame(parent, style="Panel.TFrame")
        row.pack(fill=X, pady=(6, 2))
        header = ttk.Frame(row, style="Panel.TFrame")
        header.pack(fill=X)
        ttk.Label(header, text=label, style="Hint.TLabel").pack(side=LEFT)
        value_var = tk.StringVar(value="")

        def _format_value(raw: float) -> str:
            if isinstance(variable, tk.IntVar) or resolution >= 1.0:
                return f"{int(round(raw))}"
            return value_format.format(raw)

        def _snap(raw: float) -> float:
            if resolution <= 0:
                return raw
            steps = round((raw - minimum) / resolution)
            snapped = minimum + steps * resolution
            snapped = max(minimum, min(maximum, snapped))
            if isinstance(variable, tk.IntVar) or resolution >= 1.0:
                return float(int(round(snapped)))
            return round(snapped, 6)

        def _sync_label(*_args) -> None:
            try:
                raw = float(variable.get())
                if display_formatter is not None:
                    value_var.set(display_formatter(raw))
                else:
                    value_var.set(_format_value(raw))
            except Exception:
                value_var.set("—")

        def _on_slide(raw: str) -> None:
            try:
                snapped = _snap(float(raw))
            except Exception:
                return
            current = None
            try:
                current = float(variable.get())
            except Exception:
                pass
            if isinstance(variable, tk.IntVar):
                as_int = int(round(snapped))
                if current is None or int(round(current)) != as_int:
                    variable.set(as_int)
            else:
                if current is None or abs(current - snapped) > 1e-9:
                    variable.set(snapped)
            _sync_label()
            if on_change is not None:
                on_change(snapped)

        ttk.Label(header, textvariable=value_var, style="Value.TLabel").pack(side=RIGHT)
        try:
            initial = float(variable.get())
        except Exception:
            initial = float(minimum)
        scale = ttk.Scale(
            row,
            from_=minimum,
            to=maximum,
            orient="horizontal",
            command=_on_slide,
        )
        scale.set(initial)
        scale.pack(fill=X, pady=(2, 0))
        _sync_label()

        def _on_var_write(*_args) -> None:
            try:
                desired = _snap(float(variable.get()))
            except Exception:
                return
            try:
                if abs(float(scale.get()) - desired) > 1e-9:
                    scale.set(desired)
            except Exception:
                pass
            _sync_label()

        try:
            variable.trace_add("write", _on_var_write)
        except Exception:
            pass

    def _pick_input(self) -> None:
        file_path = filedialog.askopenfilename(
            title="Select input video or image",
            filetypes=[
                ("Video files", "*.mp4 *.mov *.mkv *.webm"),
                ("Image files", "*.png *.jpg *.jpeg *.webp *.bmp *.tif *.tiff"),
                ("All files", "*.*"),
            ],
        )
        if not file_path:
            return
        self._cancel_preview()
        self.preview_cancel_event = threading.Event()
        self._set_preview_cancel_enabled(True)
        self.preview_progress_var.set(0.0)
        self.preview_status_var.set("Reading source metadata…")
        self.preview_crop_center = (0.5, 0.5)
        self.input_video_var.set(file_path)
        input_path = Path(file_path)
        if PipelineRunner.is_image_input(input_path):
            output_name = f"{input_path.stem}_pixelforge_upscaled.png"
            self.output_video_var.set(str(input_path.with_name(output_name)))
        else:
            output_name = f"{input_path.stem}_pixelforge_upscaled.mp4"
            self.output_video_var.set(str(input_path.with_name(output_name)))

        self._sync_target_dimensions_from_source(input_path)
        self._apply_frame_rate_target(file_path)
        self._normalize_interpolation_choice(show_feedback=True)

        self._auto_prepare_after_input()

    def _normalize_interpolation_choice(self, show_feedback: bool = False) -> None:
        if not self.enable_interpolation_var.get():
            return
        candidate = self.input_video_var.get().strip()
        if not candidate:
            return

        try:
            source_fps = float(PipelineRunner.get_fps(Path(candidate)))
            target_fps = int(self.target_fps_var.get())
        except Exception:
            return

        if target_fps > (source_fps + 0.5):
            return

        higher_targets = [fps for fps in FPS_OPTIONS if fps > (source_fps + 0.5)]
        if higher_targets:
            new_target = int(higher_targets[0])
            if new_target != target_fps:
                self.target_fps_var.set(new_target)
                if show_feedback:
                    self.log_queue.put(
                        f"[INFO] Interpolation target FPS auto-adjusted from {target_fps} to {new_target} (source FPS {source_fps:.2f})."
                    )
            return

        self.enable_interpolation_var.set(False)
        self.target_fps_var.set(max(1, int(round(source_fps))))
        if show_feedback:
            self.log_queue.put(
                f"[INFO] Interpolation auto-disabled: source FPS is already {source_fps:.2f}, so there is no higher target FPS to generate."
            )

    def _sync_target_fps_to_source_if_needed(self, input_path: str | Path | None = None) -> None:
        if self.enable_interpolation_var.get():
            return
        candidate = str(input_path or self.input_video_var.get()).strip()
        if not candidate:
            return
        try:
            fps = PipelineRunner.get_fps(Path(candidate))
            self.target_fps_var.set(max(1, int(round(fps))))
        except Exception:
            pass

    def _apply_frame_rate_target(self, input_path: str | Path | None = None) -> None:
        candidate = str(input_path or self.input_video_var.get()).strip()
        if not candidate:
            return
        path = Path(candidate)
        if PipelineRunner.is_image_input(path):
            self.frame_rate_target_var.set("Keep source")
            self.target_fps_var.set(30)
            self.enable_interpolation_var.set(False)
            return
        try:
            source_fps = PipelineRunner.get_fps(path)
        except Exception:
            source_fps = 30.0
        enabled, target_fps = frame_rate_choice(self.frame_rate_target_var.get(), source_fps)
        self.target_fps_var.set(target_fps)
        self.enable_interpolation_var.set(enabled)
        if enabled:
            self.interp_engine_var.set(INTERP_ENGINE_RIFE)
            self.rife_model_var.set("rife-v4.25")
            self._sync_rife_display_from_model()
            self.log_queue.put(
                f"[INFO] Smooth 60 FPS selected: RIFE will generate motion frames ({source_fps:.3f} -> 60 FPS)."
            )
        elif self.frame_rate_target_var.get() == "Smooth 60 FPS" and source_fps >= 59.5:
            self.frame_rate_target_var.set("Keep source")
            self.log_queue.put(
                f"[INFO] Source is already {source_fps:.3f} FPS; PixelForge will preserve it without interpolation."
            )

    def _recommend_realesrgan_threads(self, gpu_name: str | None = None) -> str:
        gpu_text = (gpu_name or self._detect_primary_gpu_name() or "").lower()
        if "rtx 50" in gpu_text or "rtx 40" in gpu_text:
            return "4:4:4"
        if "rtx" in gpu_text:
            return "3:3:3"
        if "radeon" in gpu_text or "rx " in gpu_text or "arc" in gpu_text:
            return "2:2:2"
        if "gtx 16" in gpu_text or "gtx 10" in gpu_text:
            return "2:2:2"
        if "intel" in gpu_text or "iris" in gpu_text or "uhd" in gpu_text:
            return "1:2:2"
        return "2:2:2"

    def _refresh_auto_thread_recommendation(self, force: bool = False) -> None:
        recommended = self._recommend_realesrgan_threads()
        current = self.threads_var.get().strip()
        if force or not current or current == self._auto_threads_value:
            self.threads_var.set(recommended)
        self._auto_threads_value = recommended

    def _billing_endpoint(self, endpoint: str) -> str:
        base = self.billing_api_base_var.get().strip().rstrip("/")
        return f"{base}{endpoint}"

    def _use_embedded_billing(self) -> bool:
        return isinstance(self.billing_backend, EmbeddedBillingBackend)

    @staticmethod
    def _generate_billing_token() -> str:
        return f"v11b-{uuid.uuid4().hex[:20]}"

    def _load_billing_state(self) -> None:
        try:
            if not self.billing_state_file.exists():
                return
            data = json.loads(self.billing_state_file.read_text(encoding="utf-8"))
            token = str(data.get("token", "")).strip()
            api_base = str(data.get("api_base", "")).strip()
            last_session = str(data.get("last_session_id", "")).strip()
            last_url = str(data.get("last_checkout_url", "")).strip()
            recovery_email = str(data.get("recovery_email", "")).strip()
            if token:
                self.billing_token_var.set(token)
            if (
                api_base.lower() in {"", "embedded://local", "local", "embedded"}
                and not self._use_embedded_billing()
            ):
                api_base = self.billing_api_default
            if api_base:
                # Repair persisted bad migration target so the UI field matches the live API.
                lowered = api_base.lower()
                if "/api/knight-account" in lowered:
                    api_base = re.sub(r"(?i)/api/knight-account", "/api/pixelforge-license", api_base)
                self.billing_api_base_var.set(api_base)
                if not self._use_embedded_billing():
                    self.billing_backend = RemoteBillingBackend(api_base, self.machine_id, APP_VERSION)
            if last_session:
                self.checkout_session_var.set(last_session)
            if last_url:
                self.checkout_url_var.set(last_url)
            if recovery_email:
                self.recovery_email_var.set(recovery_email)
        except Exception:
            pass

    def _save_billing_state(self) -> None:
        payload = {
            "token": self.billing_token_var.get().strip(),
            "api_base": self.billing_api_base_var.get().strip(),
            "last_session_id": self.checkout_session_var.get().strip(),
            "last_checkout_url": self.checkout_url_var.get().strip(),
            "recovery_email": self.recovery_email_var.get().strip(),
            "updated_at": datetime.now().isoformat(timespec="seconds"),
        }
        self.billing_state_file.write_text(json.dumps(payload, indent=2), encoding="utf-8")
        self.billing_status_var.set(f"Billing state saved: {self.billing_state_file.name}")
        self.log_queue.put(f"[INFO] Billing state saved to {self.billing_state_file}")

    def _refresh_billing_status(self, silent: bool = False) -> None:
        if not self._use_embedded_billing():
            self._refresh_billing_status_async()
            return
        token = self.billing_token_var.get().strip()
        if not token:
            self.available_credits_var.set("0")
            self._set_header_registration_state(False)
            if not silent:
                self.billing_status_var.set("Billing: generate or enter a token first.")
            return
        try:
            if self._use_embedded_billing():
                self._ensure_free_trial_for_token(token)
            status = self.billing_backend.get_status(token)
            self._apply_billing_status(status, token)
        except Exception as exc:
            self.available_credits_var.set("--")
            self._set_header_registration_state(False)
            if not silent:
                self.billing_status_var.set(f"Billing status check failed: {exc}")

    def _apply_billing_status(self, status: dict, token: str = "") -> None:
        credits = int(status.get("credits", 0) or 0)
        paid = int(status.get("paid_credits", 0) or 0)
        trial = int(status.get("free_trial_remaining", 0) or 0)
        pro_active = bool(status.get("pro_active", False) or status.get("unlimited", False))
        plans = status.get("plans", [])
        self._server_billing_plans = [item for item in plans if isinstance(item, dict)] if isinstance(plans, list) else []
        email_linked = bool(status.get("email_linked", False))
        linked_email = str(status.get("linked_email") or "").strip()
        self._set_header_registration_state(email_linked, linked_email)
        self.available_credits_var.set("PRO" if pro_active else str(credits))
        if self._use_embedded_billing():
            self.billing_status_var.set(
                f"Billing: local developer token {token[:12]}... has {credits} credits (paid: {paid}, trial: {trial})."
            )
        elif pro_active:
            self.billing_status_var.set("Billing: PixelForge AI Pro lifetime entitlement active (unlimited local renders).")
        else:
            self.billing_status_var.set(
                f"Billing: {credits} credits available ({paid} purchased + {trial} trial)."
            )

    def _refresh_billing_status_async(self) -> None:
        if self._use_embedded_billing():
            self._refresh_billing_status(silent=True)
            return
        token = self.billing_token_var.get().strip()

        def _worker() -> None:
            try:
                status = self.billing_backend.get_status(token)
                self.after(0, lambda: self._apply_billing_status(status, token))
            except Exception as exc:
                self.log_queue.put(f"[WARN] Billing status unavailable: {exc}")
                self.after(0, lambda: self.available_credits_var.set("--"))

        threading.Thread(target=_worker, name="billing-status", daemon=True).start()

    def _record_telemetry_event(self, event_name: str, metadata: dict | None = None) -> None:
        if not self.telemetry_enabled or self._use_embedded_billing():
            return
        try:
            self.billing_backend.record_event(event_name, metadata or {})
        except Exception as exc:
            self.log_queue.put(f"[DEBUG] Anonymous diagnostics skipped: {exc}")

    def _record_telemetry_event_async(self, event_name: str, metadata: dict | None = None) -> None:
        threading.Thread(
            target=self._record_telemetry_event,
            args=(event_name, metadata or {}),
            name=f"telemetry-{event_name}",
            daemon=True,
        ).start()

    def _record_startup_telemetry(self) -> None:
        if not self.telemetry_enabled or self._use_embedded_billing():
            return

        def _worker() -> None:
            self._record_telemetry_event("app_open", {"outcome": "opened"})
            if self.telemetry_first_launch_file.exists():
                return
            try:
                result = self.billing_backend.record_event("first_launch", {"outcome": "installed"})
                if result.get("ok"):
                    self.telemetry_first_launch_file.write_text(APP_VERSION, encoding="utf-8")
            except Exception as exc:
                self.log_queue.put(f"[DEBUG] First-launch diagnostics skipped: {exc}")

        threading.Thread(target=_worker, name="telemetry-startup", daemon=True).start()

    def _queue_pending_billing_commit(self, reservation_id: str, credits: int) -> None:
        if not reservation_id:
            return
        try:
            payload: list[dict] = []
            if self.billing_pending_commits_file.exists():
                loaded = json.loads(self.billing_pending_commits_file.read_text(encoding="utf-8"))
                if isinstance(loaded, list):
                    payload = [item for item in loaded if isinstance(item, dict)]
            if not any(str(item.get("reservation_id")) == reservation_id for item in payload):
                payload.append(
                    {
                        "reservation_id": reservation_id,
                        "credits": int(credits),
                        "queued_at": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
                    }
                )
            self.billing_pending_commits_file.write_text(json.dumps(payload, indent=2), encoding="utf-8")
        except Exception as exc:
            self.log_queue.put(f"[ERROR] Could not save pending billing confirmation: {exc}")

    def _retry_pending_billing_commits_async(self) -> None:
        if self._use_embedded_billing() or not self.billing_pending_commits_file.exists():
            return

        def _worker() -> None:
            try:
                loaded = json.loads(self.billing_pending_commits_file.read_text(encoding="utf-8"))
                pending = [item for item in loaded if isinstance(item, dict)] if isinstance(loaded, list) else []
            except Exception:
                return
            remaining: list[dict] = []
            token = self.billing_token_var.get().strip()
            for item in pending:
                reservation_id = str(item.get("reservation_id") or "").strip()
                try:
                    result = self.billing_backend.commit_reservation(token, reservation_id)
                    if result.get("ok"):
                        self.log_queue.put(f"[INFO] Confirmed previously pending render charge: {reservation_id}.")
                        continue
                except Exception as exc:
                    item["last_error"] = str(exc)[:240]
                remaining.append(item)
            try:
                if remaining:
                    self.billing_pending_commits_file.write_text(json.dumps(remaining, indent=2), encoding="utf-8")
                else:
                    self.billing_pending_commits_file.unlink(missing_ok=True)
            except Exception:
                pass

        threading.Thread(target=_worker, name="billing-pending-commits", daemon=True).start()

    @staticmethod
    def _duration_bucket(seconds: float) -> str:
        if seconds <= 15:
            return "0-15s"
        if seconds <= 60:
            return "16-60s"
        if seconds <= 300:
            return "1-5m"
        if seconds <= 1200:
            return "5-20m"
        return "20m+"

    def _prompt_backup_email_on_login(self) -> None:
        self._maybe_prompt_backup_email(trigger="login")

    def _maybe_prompt_backup_email(self, trigger: str = "manual") -> None:
        if self._backup_email_prompt_shown_this_session or self._backup_email_prompt_active:
            return

        token = self.billing_token_var.get().strip()
        if not token or not is_valid_paid_access_token(token):
            return

        status: dict = {}
        try:
            status = self.billing_backend.get_status(token)
        except Exception as exc:
            self.log_queue.put(f"[WARN] Backup email prompt status check failed: {exc}")
            return

        credits = int(status.get("credits", 0) or 0)
        email_linked = bool(status.get("email_linked", False))
        linked_email = str(status.get("linked_email") or "").strip()
        if linked_email:
            self.recovery_email_var.set(linked_email)

        if credits <= 10 or email_linked:
            return

        self._backup_email_prompt_shown_this_session = True
        self._backup_email_prompt_active = True
        try:
            self._prompt_email_backup_after_purchase(trigger=trigger)
        finally:
            self._backup_email_prompt_active = False

    def _cleanup_output_if_canceled(self) -> None:
        if not self._stop_requested_by_user:
            return
        output_path = self._current_run_output
        if output_path and output_path.exists() and output_path.is_file():
            try:
                output_path.unlink(missing_ok=True)
                self.log_queue.put(f"[INFO] Removed partial output after cancel: {output_path}")
            except Exception as exc:
                self.log_queue.put(f"[WARN] Could not remove partial output after cancel: {exc}")

    @staticmethod
    def _trial_claim_key() -> str:
        computer = (os.environ.get("COMPUTERNAME") or "unknown-device").strip().lower()
        return f"device:{computer}"

    def _ensure_free_trial_for_token(self, token: str) -> None:
        if not token or self.free_trial_credits <= 0:
            return
        if not is_valid_paid_access_token(token):
            return
        claim_key = self._trial_claim_key()
        self.billing_store.claim_free_trial(token, claim_key, self.free_trial_credits, source="startup_free_trial")

    @staticmethod
    def _normalize_email(email: str) -> str:
        return (email or "").strip().lower()

    def _send_recovery_email(self, to_email: str, token: str) -> tuple[bool, str]:
        # Reload env overrides first so newly saved billing.env values are picked up immediately.
        _load_runtime_env_overrides()
        self._refresh_smtp_config()
        if not self.smtp_configured:
            return False, "SMTP is not configured. Set V11B_SMTP_* env vars to enable email recovery."
        
        try:
            # Build a signed recovery token so credits can be restored on any device
            try:
                paid_credits = int(self.billing_store.get_status(token).get("paid_credits", 0))
            except Exception:
                paid_credits = 0
            recovery_token = _build_recovery_token(paid_credits, to_email)
            body = (
                "Your PixelForge AI recovery code is:\n\n"
                f"  {recovery_token}\n\n"
                "Use Access Codes \u2192 Have an Access Code? to restore your credits on any device or reinstall.\n"
                f"This code contains {paid_credits} paid credit{'s' if paid_credits != 1 else ''}.\n"
            )
            msg = MIMEText(body, "plain", "utf-8")
            msg["Subject"] = "PixelForge AI Access Code Backup"
            msg["From"] = self.smtp_from
            msg["To"] = to_email
            
            # Retry logic matching Display Control+ implementation
            last_error = "unknown"
            for attempt in range(1, self.smtp_retry_attempts + 1):
                try:
                    with smtplib.SMTP(self.smtp_host, self.smtp_port, timeout=20) as server:
                        server.ehlo()
                        if server.has_extn("starttls"):
                            server.starttls()
                            server.ehlo()
                        server.login(self.smtp_user, self.smtp_pass)
                        server.sendmail(self.smtp_from, [to_email], msg.as_string())
                    self.billing_store.record_recovery_sent(to_email)
                    return True, "Access code email sent."
                except Exception as exc:
                    last_error = str(exc)
                    if attempt < self.smtp_retry_attempts:
                        time.sleep(self.smtp_retry_delay_sec)
            
            return False, f"Failed to send recovery email after {self.smtp_retry_attempts} attempt(s): {last_error}"
        except Exception as exc:
            return False, f"Failed to send recovery email: {exc}"

    def _link_email_to_current_token(self, email_override: str | None = None, show_feedback: bool = True) -> tuple[bool, str]:
        token = self.billing_token_var.get().strip()
        email_source = self.recovery_email_var.get() if email_override is None else email_override
        email = self._normalize_email(email_source)
        if not token or not is_valid_paid_access_token(token):
            msg = "A valid access token is required first."
            if show_feedback:
                messagebox.showwarning("Invalid Token", msg)
            return False, msg
        ok, msg = self.billing_store.link_email(token, email)
        if ok:
            self.billing_status_var.set(msg)
            self.log_queue.put(f"[INFO] {msg}")
            self._set_header_registration_state(True, email)
            self._save_billing_state()
            self._refresh_billing_status(silent=True)
        else:
            if show_feedback:
                messagebox.showwarning("Email Link Failed", msg)
        return ok, msg

    def _recover_access_code_by_email(self) -> None:
        email = self._normalize_email(self.recovery_email_var.get())
        if not email:
            messagebox.showwarning("Email Required", "Enter your linked recovery email first.")
            return
        token = self.billing_store.get_token_by_email(email)
        if not token:
            messagebox.showwarning("Not Found", "No account is linked to that email.")
            return
        ok, msg = self._send_recovery_email(email, token)
        if ok:
            self.billing_status_var.set(msg)
            self.log_queue.put(f"[INFO] Recovery email sent to {email}.")
        else:
            self.billing_status_var.set(msg)
            self.log_queue.put(f"[WARN] {msg}")

    def _open_access_code_dialog(self) -> None:
        dialog = tk.Toplevel(self)
        dialog.title("Restore By Access Code")
        dialog.geometry("520x180")
        dialog.resizable(False, False)
        dialog.configure(bg="#0a1220")

        frame = ttk.Frame(dialog, padding=12, style="Root.TFrame")
        frame.pack(fill=BOTH, expand=True)
        ttk.Label(frame, text="Paste your access code to restore this account.", style="Hint.TLabel").pack(anchor=W, pady=(0, 8))

        local_code_var = tk.StringVar(value=self.access_code_input_var.get())
        row = ttk.Frame(frame)
        row.pack(fill=X)
        ttk.Label(row, text="Access Code", width=14).pack(side=LEFT)
        ttk.Entry(row, textvariable=local_code_var).pack(side=LEFT, fill=X, expand=True)

        def apply_code() -> None:
            code = local_code_var.get().strip()
            self.access_code_input_var.set(code)
            self._apply_access_code(code)
            dialog.destroy()

        btns = ttk.Frame(frame)
        btns.pack(fill=X, pady=(10, 0))
        ttk.Button(btns, text="Restore", command=apply_code, style="Accent.TButton").pack(side=LEFT)
        ttk.Button(btns, text="Cancel", command=dialog.destroy).pack(side=LEFT, padx=6)

    def _apply_access_code(self, code: str) -> None:
        token = (code or "").strip()

        # Only signed recovery tokens (v11b2.xxx) are valid here.
        payload = _verify_recovery_token(token)
        if payload is None:
            messagebox.showwarning(
                "Invalid Recovery Code",
                "That code is not a valid PixelForge AI recovery code.\n\n"
                "Recovery codes start with 'v11b2.' and are sent to your email when you back up your account.\n\n"
                "Check your inbox for a 'PixelForge AI Access Code Backup' email.",
            )
            return

        credits = int(payload.get("c", 0))
        email = str(payload.get("e") or "").strip()
        if credits <= 0:
            messagebox.showwarning("Invalid Recovery Code", "This recovery code contains no credits to restore.")
            return

        current = self.billing_token_var.get().strip()
        if not current or not is_valid_paid_access_token(current):
            current = self._generate_billing_token()
            self.billing_token_var.set(current)
        self.billing_store.add_credits(current, credits, source="recovery_token")
        if email:
            self.billing_store.link_email(current, email)
            self.recovery_email_var.set(email)
            self._set_header_registration_state(True, email)
        self._save_billing_state()
        self._refresh_billing_status(silent=True)
        self.billing_status_var.set(f"Recovery code applied. {credits} paid credit(s) restored.")
        self.log_queue.put(f"[INFO] Recovery code applied: {credits} paid credits restored to your account.")
        if email:
            self.log_queue.put(f"[INFO] Account email confirmed: {email}")
        messagebox.showinfo(
            "Credits Restored",
            f"{credits} paid credit{'s' if credits != 1 else ''} have been restored to your account."
            + (f"\n\nEmail {email} has been linked to this installation." if email else ""),
        )

    def _redeem_credit_code(self) -> None:
        token = self.billing_token_var.get().strip()
        code = self.credit_code_var.get().strip()
        if not token or not is_valid_paid_access_token(token):
            messagebox.showwarning("Invalid Token", "A valid access token is required first.")
            return
        ok, balance, msg = self.billing_store.redeem_credit_code(token, code)
        if ok:
            self.billing_status_var.set(f"{msg} Balance: {balance}.")
            self.log_queue.put(f"[INFO] {msg} Balance: {balance}.")
            self._refresh_billing_status(silent=True)
        else:
            self.billing_status_var.set(msg)
            self.log_queue.put(f"[WARN] {msg}")

    def _upsert_test_credit_code(self) -> None:
        code = self.admin_code_var.get().strip()
        credits = int(self.admin_code_credits_var.get())
        try:
            self.billing_store.upsert_credit_code(code, credits, active=True)
            self.billing_status_var.set(f"Test code {code.upper()} is active for {credits} credits.")
            self.log_queue.put(f"[INFO] Test code {code.upper()} set to {credits} credits.")
        except Exception as exc:
            messagebox.showwarning("Code Error", str(exc))

    def _disable_test_credit_code(self) -> None:
        code = self.admin_code_var.get().strip()
        if not code:
            messagebox.showwarning("Code Required", "Enter a test code name first.")
            return
        self.billing_store.set_code_active(code, False)
        self.billing_status_var.set(f"Code {code.upper()} disabled.")
        self.log_queue.put(f"[WARN] Code {code.upper()} disabled.")

    def _reset_current_paid_credits(self) -> None:
        token = self.billing_token_var.get().strip()
        if not token or not is_valid_paid_access_token(token):
            messagebox.showwarning("Invalid Token", "A valid access token is required first.")
            return
        new_balance = self.billing_store.set_paid_credits(token, 0, source="manual_test_reset")
        self.billing_status_var.set(f"Paid credits reset to 0. Current total balance: {new_balance}.")
        self.log_queue.put(f"[WARN] Paid credits reset to 0 for token {token[:12]}...")
        self._refresh_billing_status(silent=True)

    @staticmethod
    def _collect_processing_metrics(settings: PipelineSettings) -> tuple[float, float, float, int, int, int]:
        duration = PipelineRunner.get_video_duration(settings.input_video)
        fps = PipelineRunner.get_fps(settings.input_video)
        width = int(PipelineRunner._ffprobe_value(settings.input_video, "width") or 0)
        height = int(PipelineRunner._ffprobe_value(settings.input_video, "height") or 0)
        effective_duration = duration
        if settings.start_time > 0:
            effective_duration = max(0.1, duration - settings.start_time)
        if settings.clip_duration > 0:
            effective_duration = min(effective_duration, settings.clip_duration)
        frame_count = PipelineRunner.get_frame_count(settings.input_video, duration_override=effective_duration)
        return duration, fps, effective_duration, frame_count, max(1, width), max(1, height)

    @staticmethod
    def _calculate_processing_credit_cost(
        settings: PipelineSettings,
        effective_duration: float,
        source_fps: float | None = None,
    ) -> tuple[int, str]:
        started_minutes = max(1, math.ceil(effective_duration / 60.0))
        multiplier = 1.0
        multiplier += max(0, settings.scale - 2) * 0.30
        interp_needed = bool(settings.enable_interpolation)
        if source_fps is not None:
            interp_needed = interp_needed and (float(settings.target_fps) > (float(source_fps) + 0.5))

        if interp_needed:
            multiplier += 0.90
            if settings.target_fps >= 60:
                multiplier += 0.35
        elif settings.target_fps >= 48:
            multiplier += 0.10
        if settings.enable_sharpen:
            multiplier += 0.20
        if settings.enable_color:
            multiplier += 0.12
        if settings.denoise > 0:
            multiplier += min(0.35, settings.denoise * 0.08)
        if settings.apply_final_scale and settings.target_height >= 2160:
            multiplier += 0.20
        if settings.encode_preset in {"medium", "slow"}:
            multiplier += 0.15
        if settings.model == "realesrgan-x4plus":
            multiplier += 0.20
        credits = max(1, math.ceil(started_minutes * multiplier))
        breakdown = f"{started_minutes} started minute(s) x {multiplier:.2f} complexity"
        return credits, breakdown

    @staticmethod
    def _post_form_json(url: str, data: dict[str, str], timeout: float = 20.0) -> tuple[int, dict]:
        encoded = urlencode(data).encode("utf-8")
        request = Request(url, data=encoded, method="POST")
        request.add_header("Content-Type", "application/x-www-form-urlencoded")
        try:
            with urlopen(request, timeout=timeout) as response:
                body = response.read().decode("utf-8", errors="replace")
                return int(response.status), json.loads(body or "{}")
        except HTTPError as exc:
            body = exc.read().decode("utf-8", errors="replace") if hasattr(exc, "read") else ""
            parsed = {"error": body or str(exc)}
            try:
                parsed = json.loads(body or "{}")
            except Exception:
                pass
            return int(getattr(exc, "code", 500) or 500), parsed
        except URLError as exc:
            return 0, {"error": str(exc)}

    def _open_checkout_window(self, checkout_url: str) -> bool:
        url = checkout_url.strip()
        if not url:
            messagebox.showwarning("Missing URL", "No checkout URL is available.")
            return False

        if not WEBVIEW_AVAILABLE:
            messagebox.showerror(
                "Checkout Unavailable",
                "In-app checkout requires pywebview runtime, which is missing from this build.",
            )
            self.log_queue.put("[ERROR] In-app checkout unavailable: pywebview runtime missing.")
            return False

        try:
            if getattr(sys, "frozen", False):
                cmd = [sys.executable, "--checkout-window", url]
            else:
                cmd = [sys.executable, str(Path(__file__)), "--checkout-window", url]
            subprocess.Popen(cmd, creationflags=_NO_WINDOW)
            self.billing_status_var.set(
                "Checkout opened in a new app window. Complete payment there, then return and click Confirm Payment."
            )
            self.log_queue.put("[INFO] Checkout opened in app window (pywebview).")
            return True
        except Exception as exc:
            messagebox.showerror("Checkout Failed", f"Could not open in-app checkout window: {exc}")
            self.log_queue.put(f"[ERROR] Could not open in-app checkout window: {exc}")
            return False

    def _open_checkout_from_field(self) -> None:
        self._open_checkout_window(self.checkout_url_var.get())

    @staticmethod
    def _mask_secret_key(secret_key: str) -> str:
        key = str(secret_key or "").strip()
        if not key:
            return "(missing)"
        if len(key) <= 10:
            return "*" * len(key)
        return f"{key[:7]}...{key[-4:]}"

    def _is_dev_bypass_enabled(self) -> bool:
        return bool(self.debug_dev_bypass_var.get())

    def _refresh_billing_debug_snapshot(self) -> None:
        if not hasattr(self, "debug_stripe_mode_var"):
            return
        mode = getattr(self.billing_backend, "stripe_mode", "unknown")
        secret = getattr(self.billing_backend, "stripe_secret_key", "")
        self.debug_stripe_mode_var.set(f"mode={str(mode).upper()}")
        self.debug_key_hint_var.set(f"key={self._mask_secret_key(secret)}")
        self.debug_smtp_status_var.set("smtp=CONFIGURED" if self.smtp_configured else "smtp=MISSING (set V11B_SMTP_*)")

    def _refresh_smtp_config(self) -> None:
        # Try to load SMTP config from env vars (same as Display Control+)
        self.smtp_host = _env_first(["V11B_SMTP_HOST", "PIXELFORGE_SMTP_HOST", "VIDEOFORGE_SMTP_HOST", "SMTP_HOST"])
        try:
            self.smtp_port = int(_env_first(["V11B_SMTP_PORT", "PIXELFORGE_SMTP_PORT", "VIDEOFORGE_SMTP_PORT", "SMTP_PORT"], "587"))
        except Exception:
            self.smtp_port = 587
        self.smtp_user = _env_first(["V11B_SMTP_USER", "PIXELFORGE_SMTP_USER", "VIDEOFORGE_SMTP_USER", "SMTP_USER"])
        self.smtp_pass = _env_first(["V11B_SMTP_PASS", "PIXELFORGE_SMTP_PASS", "VIDEOFORGE_SMTP_PASS", "SMTP_PASS"]).replace(" ", "")
        self.smtp_from = _env_first(["V11B_SMTP_FROM", "PIXELFORGE_SMTP_FROM", "VIDEOFORGE_SMTP_FROM", "SMTP_FROM"])
        try:
            self.smtp_retry_attempts = max(1, int(os.environ.get("SMTP_RETRY_ATTEMPTS", "3")))
        except Exception:
            self.smtp_retry_attempts = 3
        try:
            self.smtp_retry_delay_sec = max(0.5, float(os.environ.get("SMTP_RETRY_DELAY_SEC", "1.5")))
        except Exception:
            self.smtp_retry_delay_sec = 1.5
        self.smtp_configured = bool(self.smtp_host and self.smtp_user and self.smtp_pass and self.smtp_from)

    def _try_import_smtp_from_env_file(self, silent: bool = False) -> bool:
        configured_now = bool(self.smtp_host and self.smtp_user and self.smtp_pass and self.smtp_from)
        if configured_now:
            return True

        custom_env_path = _env_first(["V11B_SMTP_ENV_PATH"], "")
        candidates: list[Path] = []
        if custom_env_path:
            candidates.append(Path(custom_env_path))
        candidates.append(_APP_DIR / ".env")

        vf_env = None
        for path in candidates:
            try:
                if path.exists() and path.is_file():
                    vf_env = path
                    break
            except Exception:
                continue

        if vf_env is None:
            return False

        data = _parse_env_file(vf_env)
        host = str(data.get("SMTP_HOST", "")).strip()
        port = str(data.get("SMTP_PORT", "")).strip() or "587"
        user = str(data.get("SMTP_USER", "")).strip()
        secret = str(data.get("SMTP_PASS", "")).strip()
        sender = str(data.get("SMTP_FROM", "")).strip()
        if not (host and user and secret and sender):
            return False

        updates = {
            "V11B_SMTP_HOST": host,
            "V11B_SMTP_PORT": port,
            "V11B_SMTP_USER": user,
            "V11B_SMTP_PASS": secret,
            "V11B_SMTP_FROM": sender,
            # Keep plain SMTP aliases too, matching VideoForge style.
            "SMTP_HOST": host,
            "SMTP_PORT": port,
            "SMTP_USER": user,
            "SMTP_PASS": secret,
            "SMTP_FROM": sender,
        }
        try:
            target_env = _PERSISTENT_DATA_DIR / "billing.env"
            _upsert_env_file(target_env, updates)
            for key, value in updates.items():
                os.environ[key] = value
            self.smtp_host = host
            try:
                self.smtp_port = int(port)
            except Exception:
                self.smtp_port = 587
            self.smtp_user = user
            self.smtp_pass = secret
            self.smtp_from = sender
            self.smtp_configured = True
            self._refresh_billing_debug_snapshot()
            if not silent:
                messagebox.showinfo(
                    "SMTP Imported",
                    f"Imported SMTP settings from env file:\n{vf_env}",
                    parent=self.billing_debug_window if self.billing_debug_window and self.billing_debug_window.winfo_exists() else self,
                )
            self.log_queue.put(f"[INFO] Imported SMTP settings from env file: {vf_env}")
            return True
        except Exception as exc:
            self.log_queue.put(f"[WARN] Failed to import SMTP from env file: {exc}")
            return False

    def _open_smtp_setup_dialog(self) -> bool:
        saved = {"value": False}
        dialog = tk.Toplevel(self)
        dialog.title("SMTP Setup")
        dialog.minsize(560, 300)
        dialog.configure(bg="#0a1220")
        dialog.transient(self.billing_debug_window if self.billing_debug_window and self.billing_debug_window.winfo_exists() else self)

        frame = ttk.Frame(dialog, padding=12, style="Root.TFrame")
        frame.pack(fill=BOTH, expand=True)

        ttk.Label(frame, text="Configure SMTP For Recovery Emails", style="BillingSectionTitle.TLabel").pack(anchor=W)
        ttk.Label(
            frame,
            text="Enter your SMTP settings once. They will be saved in AppData billing.env.",
            style="Hint.TLabel",
            wraplength=520,
            justify=LEFT,
        ).pack(anchor=W, pady=(4, 10))

        host_var = tk.StringVar(value=self.smtp_host or "smtp.zoho.com")
        port_var = tk.StringVar(value=str(self.smtp_port or 587))
        user_var = tk.StringVar(value=self.smtp_user)
        pass_var = tk.StringVar(value=self.smtp_pass)
        from_var = tk.StringVar(value=self.smtp_from or self.smtp_user)

        self._labeled_entry(frame, "SMTP Host", host_var)
        self._labeled_entry(frame, "SMTP Port", port_var)
        self._labeled_entry(frame, "SMTP User (email)", user_var)

        pass_row = ttk.Frame(frame)
        pass_row.pack(fill=X, pady=2)
        ttk.Label(pass_row, text="SMTP App Password", width=26).pack(side=LEFT)
        ttk.Entry(pass_row, textvariable=pass_var, show="*").pack(side=LEFT, fill=X, expand=True)

        self._labeled_entry(frame, "SMTP From", from_var)

        def _save_smtp() -> None:
            host = host_var.get().strip()
            port_text = port_var.get().strip() or "587"
            user = user_var.get().strip()
            secret = pass_var.get().strip()
            sender = from_var.get().strip() or user

            if not host or not user or not secret or not sender:
                messagebox.showwarning("Missing Fields", "Host, User, Password, and From are required.", parent=dialog)
                return
            try:
                port = int(port_text)
            except Exception:
                messagebox.showwarning("Invalid Port", "SMTP Port must be a number.", parent=dialog)
                return

            updates = {
                "V11B_SMTP_HOST": host,
                "V11B_SMTP_PORT": str(port),
                "V11B_SMTP_USER": user,
                "V11B_SMTP_PASS": secret,
                "V11B_SMTP_FROM": sender,
            }
            target_env = _PERSISTENT_DATA_DIR / "billing.env"
            try:
                _upsert_env_file(target_env, updates)
                for key, value in updates.items():
                    os.environ[key] = value
                self._refresh_smtp_config()
                self._refresh_billing_debug_snapshot()
                self.billing_status_var.set("SMTP settings saved. You can now send recovery emails.")
                self.log_queue.put(f"[INFO] SMTP settings saved to {target_env}.")
                saved["value"] = True
                messagebox.showinfo("SMTP Saved", "SMTP settings saved successfully.", parent=dialog)
                dialog.destroy()
            except Exception as exc:
                messagebox.showerror("Save Failed", f"Could not save SMTP settings: {exc}", parent=dialog)

        btn_row = ttk.Frame(frame)
        btn_row.pack(fill=X, pady=(10, 0))
        ttk.Button(btn_row, text="Save SMTP", command=_save_smtp, style="Accent.TButton").pack(side=LEFT)
        ttk.Button(btn_row, text="Cancel", command=dialog.destroy).pack(side=RIGHT)

        dialog.lift()
        dialog.focus_force()
        dialog.grab_set()
        dialog.wait_window()
        return bool(saved["value"])

    def _apply_stripe_key_override(self, secret_key: str, source_label: str) -> bool:
        normalized = str(secret_key or "").strip()
        if not normalized:
            messagebox.showwarning("Missing Key", f"No Stripe key found for {source_label}.")
            return False
        self.billing_backend.stripe_secret_key = normalized
        self.billing_backend.stripe_mode = "test" if normalized.startswith("sk_test_") else "live"
        if STRIPE_AVAILABLE:
            stripe.api_key = normalized
        self._refresh_billing_debug_snapshot()
        self.billing_status_var.set(
            f"Stripe key switched to {source_label}. Active mode: {self.billing_backend.stripe_mode.upper()}."
        )
        self.log_queue.put(f"[INFO] Stripe key switched via billing debug ({source_label}).")
        return True

    def _switch_to_live_key(self) -> None:
        live_key = _env_first(
            [
                "V11B_STRIPE_SECRET_KEY",
                "STRIPE_SECRET_KEY",
                "PIXELFORGE_STRIPE_SECRET_KEY",
                "VIDEOFORGE_STRIPE_SECRET_KEY",
                "DISPLAY_CONTROL_PLUS_STRIPE_SECRET_KEY",
                "KNIGHTLOGICS_STRIPE_SECRET_KEY",
            ]
        )
        self._apply_stripe_key_override(live_key, "LIVE env key")

    def _switch_to_test_key(self) -> None:
        test_key = _env_first(
            [
                "V11B_STRIPE_TEST_SECRET_KEY",
                "STRIPE_TEST_SECRET_KEY",
                "PIXELFORGE_STRIPE_TEST_SECRET_KEY",
                "VIDEOFORGE_STRIPE_TEST_SECRET_KEY",
            ]
        )
        if not test_key:
            messagebox.showwarning(
                "Test Key Missing",
                "Set V11B_STRIPE_TEST_SECRET_KEY (or STRIPE_TEST_SECRET_KEY) in your billing env first.",
            )
            return
        self._apply_stripe_key_override(test_key, "TEST env key")

    def _simulate_debug_credit_add(self) -> None:
        token = self.billing_token_var.get().strip()
        if not token:
            messagebox.showwarning("Missing Token", "Generate or enter an access token first.")
            return
        if not is_valid_paid_access_token(token):
            messagebox.showwarning("Invalid Token", "Billing token format is invalid.")
            return
        credits = int(self.checkout_credits_var.get() or 0)
        if credits <= 0:
            credits = 1
        fake_id = f"dbg_{uuid.uuid4().hex}"
        _, balance = self.billing_store.apply_purchase_once(fake_id, token, credits)
        self._save_billing_state()
        self._refresh_billing_status(silent=True)
        self.log_queue.put(f"[DEBUG] Simulated credit add: +{credits}, balance={balance}, id={fake_id}")
        self._on_payment_confirmed({"credited_credits": credits, "already_processed": False})

    def _open_billing_debug_window(self) -> None:
        if self.billing_debug_window and self.billing_debug_window.winfo_exists():
            self._refresh_billing_debug_snapshot()
            self.billing_debug_window.deiconify()
            self.billing_debug_window.lift()
            self.billing_debug_window.focus_force()
            try:
                self.billing_debug_window.grab_set()
            except tk.TclError:
                pass
            return

        if self.billing_window and self.billing_window.winfo_exists():
            try:
                self.billing_window.grab_release()
            except tk.TclError:
                pass

        window = tk.Toplevel(self)
        window.title("Billing Debug / Test Mode")
        window.minsize(620, 360)
        window.configure(bg="#0a1220")
        window.transient(self.billing_window if self.billing_window and self.billing_window.winfo_exists() else self)
        self.billing_debug_window = window
        window.protocol("WM_DELETE_WINDOW", self._close_billing_debug_window)

        frame = ttk.Frame(window, padding=14, style="Root.TFrame")
        frame.pack(fill=BOTH, expand=True)

        ttk.Label(frame, text="Billing Debug / Test Mode", style="BillingSectionTitle.TLabel").pack(anchor=W)
        ttk.Label(
            frame,
            text=(
                "Use this panel to switch LIVE/TEST Stripe keys and run safe local tests. "
                "Dev bypass adds credits directly without Stripe charges."
            ),
            style="Hint.TLabel",
            wraplength=560,
            justify=LEFT,
        ).pack(anchor=W, pady=(6, 10))

        self._refresh_billing_debug_snapshot()
        ttk.Label(frame, textvariable=self.debug_stripe_mode_var, style="Hint.TLabel").pack(anchor=W)
        ttk.Label(frame, textvariable=self.debug_key_hint_var, style="Hint.TLabel").pack(anchor=W, pady=(2, 10))
        ttk.Label(frame, textvariable=self.debug_smtp_status_var, style="Hint.TLabel").pack(anchor=W, pady=(0, 10))

        key_row = ttk.Frame(frame, style="Panel.TFrame")
        key_row.pack(fill=X, pady=(0, 8))
        ttk.Button(key_row, text="Switch To TEST Key", command=self._switch_to_test_key).pack(side=LEFT)
        ttk.Button(key_row, text="Switch To LIVE Key", command=self._switch_to_live_key).pack(side=LEFT, padx=6)
        ttk.Button(key_row, text="Configure SMTP", command=self._open_smtp_setup_dialog).pack(side=LEFT, padx=6)
        ttk.Button(key_row, text="Import SMTP From Env File", command=self._try_import_smtp_from_env_file).pack(side=LEFT, padx=6)

        ttk.Checkbutton(
            frame,
            text="Enable session Dev Bypass (no Stripe charge; credits added locally)",
            variable=self.debug_dev_bypass_var,
        ).pack(anchor=W, pady=(2, 10))

        actions = ttk.Frame(frame, style="Panel.TFrame")
        actions.pack(fill=X)
        ttk.Button(actions, text="Simulate Payment Success", command=self._simulate_debug_credit_add).pack(side=LEFT)
        ttk.Button(actions, text="Close", command=self._close_billing_debug_window).pack(side=RIGHT)

        ttk.Label(
            frame,
            text=(
                "Tip: Set V11B_STRIPE_TEST_SECRET_KEY in billing.env, then click 'Switch To TEST Key'. "
                "Use card 4242 4242 4242 4242 for Stripe test checkouts. Configure SMTP here for email tests."
            ),
            style="Hint.TLabel",
            wraplength=560,
            justify=LEFT,
        ).pack(anchor=W, pady=(12, 0))

        try:
            window.grab_set()
        except tk.TclError:
            pass
        window.lift()
        window.focus_force()

    def _close_billing_debug_window(self) -> None:
        window = self.billing_debug_window
        self.billing_debug_window = None
        if window and window.winfo_exists():
            try:
                window.grab_release()
            except tk.TclError:
                pass
            window.destroy()

        if self.billing_window and self.billing_window.winfo_exists():
            try:
                self.billing_window.grab_set()
            except tk.TclError:
                pass
            self.billing_window.lift()
            self.billing_window.focus_force()

    def _open_billing_window(self) -> None:
        if self.billing_window and self.billing_window.winfo_exists():
            self.billing_window.deiconify()
            self.billing_window.lift()
            self.billing_window.focus_force()
            return

        window = tk.Toplevel(self)
        window.title("License & Credits")
        window.minsize(980, 560)
        window.configure(bg="#0a1220")
        window.transient(self)
        window.protocol("WM_DELETE_WINDOW", self._close_billing_window)
        window.bind("<Escape>", lambda _event: self._close_billing_window())
        self.billing_window = window

        self.update_idletasks()
        popup_width = 1080
        popup_height = 560
        x = self.winfo_rootx() + max(0, (self.winfo_width() - popup_width) // 2)
        y = self.winfo_rooty() + max(0, (self.winfo_height() - popup_height) // 2)
        window.geometry(f"{popup_width}x{popup_height}+{x}+{y}")
        window.lift()
        window.focus_force()
        window.grab_set()

        frame = ttk.Frame(window, padding=14, style="Root.TFrame")
        frame.pack(fill=BOTH, expand=True)
        hero = ttk.Frame(frame, padding=(18, 16), style="BillingHero.TFrame")
        hero.pack(fill=X)

        hero_left = ttk.Frame(hero, style="BillingHero.TFrame")
        hero_left.pack(side=LEFT, fill=X, expand=True)
        ttk.Label(hero_left, text="PixelForge License & Credits", style="BillingHeroTitle.TLabel").pack(anchor=W)
        ttk.Label(
            hero_left,
            text="Secure checkout opens inside the app window. Available server-authorized licenses and credit packs are confirmed automatically.",
            style="BillingHeroSub.TLabel",
            wraplength=520,
            justify=LEFT,
        ).pack(anchor=W, pady=(6, 0))

        hero_right = tk.Frame(hero, bg="#102038", highlightbackground="#2d4f7b", highlightthickness=1, bd=0)
        hero_right.pack(side=RIGHT, padx=(14, 0))
        secure_row = tk.Frame(hero_right, bg="#102038")
        secure_row.pack(padx=14, pady=8)
        tk.Label(
            secure_row,
            text="✓",
            bg="#102038",
            fg="#39d98a",
            font=("Segoe UI", 11, "bold"),
        ).pack(side=LEFT, padx=(0, 6))
        tk.Label(
            secure_row,
            text="Secure Checkout",
            bg="#102038",
            fg="#6de1ff",
            font=("Segoe UI", 10, "bold"),
        ).pack(side=LEFT)

        ttk.Label(frame, text="Choose Your Package", style="BillingSectionTitle.TLabel").pack(anchor=W, pady=(16, 10))

        packages = tk.Frame(frame, bg="#0a1220")
        packages.pack(fill=BOTH, expand=True)
        packages.grid_columnconfigure(0, weight=1)
        packages.grid_columnconfigure(1, weight=1)
        packages.grid_columnconfigure(2, weight=1)

        package_definitions = self._get_billing_package_definitions()
        for index, package in enumerate(package_definitions):
            row = index // 3
            column = index % 3
            self._build_billing_package_card(packages, package).grid(
                row=row,
                column=column,
                sticky="nsew",
                padx=(0, 8) if column == 0 else (8, 8) if column == 1 else (8, 0),
                pady=(0, 12),
            )

    def _close_billing_window(self) -> None:
        window = self.billing_window
        self.billing_window = None
        if self.billing_debug_window and self.billing_debug_window.winfo_exists():
            self._close_billing_debug_window()
        if window and window.winfo_exists():
            try:
                window.grab_release()
            except tk.TclError:
                pass
            window.destroy()

    def _format_billing_price(self, cents: int) -> str:
        return f"${cents / 100:,.2f}"

    def _get_billing_package_definitions(self) -> list[dict[str, object]]:
        fallback_packages: list[dict[str, object]] = [
            {
                "title": "12 Credits",
                "plan_id": "starter_12",
                "credits": 12,
                "price_cents": 500,
                "accent": False,
                "badge": "Starter",
                "summary": "A low-cost pack for a previewed short clip.",
            },
            {
                "title": "30 Credits",
                "plan_id": "creator_30",
                "credits": 30,
                "price_cents": 1000,
                "accent": True,
                "badge": "Most Popular",
                "summary": "Best for several clips or one longer enhancement.",
            },
            {
                "title": "72 Credits",
                "plan_id": "studio_72",
                "credits": 72,
                "price_cents": 2000,
                "accent": False,
                "badge": "Best Value",
                "summary": "Lowest rate for 4K, 60 FPS, and production queues.",
            },
        ]
        server_credit_packages: list[dict[str, object]] = []
        lifetime_packages: list[dict[str, object]] = []
        for plan in getattr(self, "_server_billing_plans", []):
            plan_id = str(plan.get("id") or "").strip()
            amount = int(plan.get("amount_cents") or 0)
            credits = int(plan.get("credits") or 0)
            if amount < 100 or not plan_id:
                continue
            if plan_id != "pro_lifetime" and credits > 0:
                badge = str(plan.get("badge") or "")
                server_credit_packages.append(
                    {
                        "title": str(plan.get("label") or f"{credits} Credits"),
                        "plan_id": plan_id,
                        "credits": credits,
                        "price_cents": amount,
                        "accent": badge.lower() == "most popular",
                        "badge": badge,
                        "summary": str(plan.get("summary") or "Server-authorized PixelForge processing credits."),
                    }
                )
                continue
            if plan_id != "pro_lifetime":
                continue
            lifetime_packages.append(
                {
                    "title": str(plan.get("label") or "PixelForge AI Pro"),
                    "plan_id": "pro_lifetime",
                    "credits": 0,
                    "price_cents": amount,
                    "accent": True,
                    "badge": str(plan.get("badge") or "One-time license"),
                    "summary": "Unlimited local renders on this licensed device; no per-render credit charge.",
                }
            )
        return (server_credit_packages or fallback_packages) + lifetime_packages

    def _build_billing_package_card(self, parent: tk.Misc, package: dict[str, object]) -> tk.Frame:
        title = str(package["title"])
        plan_id = str(package.get("plan_id") or "")
        credits = int(package["credits"])
        package_price_cents = int(package.get("price_cents", credits * max(1, int(self.billing_backend.price_per_credit_cents))))
        accent = bool(package.get("accent", False))
        badge = str(package.get("badge", ""))
        summary = str(package.get("summary", ""))
        total_cents = package_price_cents
        per_credit_cents = max(1, int(round(total_cents / max(1, credits))))

        bg = "#142846" if accent else "#101d32"
        border = "#6de1ff" if accent else "#2b4870"
        title_fg = "#f6fbff" if accent else "#e6f0ff"
        meta_fg = "#abd4ff" if accent else "#9fb8d8"
        price_fg = "#7df6c7" if accent else "#dff7ff"

        card = tk.Frame(parent, bg=bg, highlightbackground=border, highlightthickness=1, bd=0, padx=16, pady=16)

        header = tk.Frame(card, bg=bg)
        header.pack(fill=X)
        tk.Label(header, text=badge, bg=bg, fg="#6de1ff", font=("Segoe UI", 9, "bold")).pack(anchor="w")
        tk.Label(header, text=title, bg=bg, fg=title_fg, font=("Segoe UI", 15, "bold")).pack(anchor="w", pady=(6, 0))

        ttk.Separator(card).pack(fill=X, pady=12)

        tk.Label(card, text=self._format_billing_price(total_cents), bg=bg, fg=price_fg, font=("Segoe UI", 21, "bold")).pack(anchor="w")
        tk.Label(
            card,
            text=(
                "One-time local Pro entitlement"
                if plan_id == "pro_lifetime"
                else f"{self._format_billing_price(per_credit_cents)} per processing credit"
            ),
            bg=bg,
            fg=meta_fg,
            font=("Segoe UI", 9),
        ).pack(anchor="w", pady=(4, 10))
        tk.Label(
            card,
            text=summary,
            bg=bg,
            fg="#d8e6ff",
            font=("Segoe UI", 9),
            justify="left",
            wraplength=220,
        ).pack(anchor="w")

        ttk.Button(
            card,
            text="Buy Now",
            command=lambda: self._purchase_credit_package(credits, package_price_cents, plan_id),
            style="Accent.TButton" if accent else "TButton",
        ).pack(fill=X, pady=(16, 0))
        return card

    def _purchase_credit_package(self, credits: int, charge_cents: int | None = None, package_name: str | None = None) -> None:
        self.checkout_credits_var.set(int(credits))
        self.checkout_amount_cents_override = max(1, int(charge_cents)) if charge_cents is not None else None
        self.checkout_package_name_override = str(package_name or "").strip()
        started = self._start_checkout()
        if started:
            self._close_billing_window()

    def _start_checkout(self) -> bool:
        if self._checkout_pending:
            messagebox.showinfo(
                "Checkout In Progress",
                "A checkout session is already open in the checkout window. Complete payment, then click Confirm Payment.",
            )
            return False

        token = self.billing_token_var.get().strip()
        if not token:
            token = self._generate_billing_token()
            self.billing_token_var.set(token)
        if not is_valid_paid_access_token(token):
            messagebox.showwarning("Invalid Token", "Billing token format is invalid. Generate a new token or fix the current one.")
            return False

        credits = int(self.checkout_credits_var.get())
        package_name = self.checkout_package_name_override
        if credits <= 0 and package_name != "pro_lifetime":
            messagebox.showwarning("Invalid Credits", "Credits must be greater than 0.")
            return False

        charge_cents = self.checkout_amount_cents_override

        # ── DEV MODE: bypass Stripe and add credits directly for local testing ──
        if self._is_dev_bypass_enabled():
            if package_name == "pro_lifetime":
                messagebox.showwarning("Dev Mode", "The local dev bypass cannot grant a server Pro entitlement.")
                return False
            if not messagebox.askyesno(
                "Dev Mode",
                f"DEV MODE is active — no real payment will occur.\n\nAdd {credits} credits to token directly?",
                parent=self.billing_window if self.billing_window and self.billing_window.winfo_exists() else self,
            ):
                return False
            fake_id = f"dev_{uuid.uuid4().hex}"
            _, balance = self.billing_store.apply_purchase_once(fake_id, token, credits)
            self._save_billing_state()
            self._refresh_billing_status(silent=True)
            self.checkout_amount_cents_override = None
            self.checkout_package_name_override = ""
            self.log_queue.put(f"[DEV] Bypassed payment — added {credits} credits. Balance={balance}.")
            self._on_payment_confirmed({"credited_credits": credits, "already_processed": False})
            return True

        # ── Start local result-intercept server ──
        if self._payment_result_server is not None:
            self._payment_result_server.stop()
        server = _PaymentResultServer()
        port = server.start()
        self._payment_result_server = server
        local_success = f"http://127.0.0.1:{port}/payment_success?session_id={{CHECKOUT_SESSION_ID}}"
        local_cancel  = f"http://127.0.0.1:{port}/payment_cancel"

        try:
            data = self.billing_backend.create_checkout_session(
                token,
                credits,
                charge_cents=charge_cents,
                package_name=package_name,
                success_url_override=local_success,
                cancel_url_override=local_cancel,
            )
            checkout_url = str(data.get("url", "")).strip()
            session_id = str(data.get("session_id", "")).strip()
        except Exception as exc:
            err = str(exc)
            self.billing_status_var.set(f"Checkout failed: {err}")
            self.log_queue.put(f"[ERROR] Checkout failed: {err}")
            self.checkout_amount_cents_override = None
            self.checkout_package_name_override = ""
            server.stop()
            self._payment_result_server = None
            return False

        self.checkout_url_var.set(checkout_url)
        self.checkout_session_var.set(session_id)
        self._save_billing_state()

        stripe_mode = getattr(self.billing_backend, "stripe_mode", "unknown")
        self.billing_status_var.set(
            f"[{stripe_mode.upper()}] Checkout opened — complete payment in the new window, it will confirm automatically."
        )
        self.log_queue.put(f"[INFO] Checkout session created: {session_id} (mode={stripe_mode})")

        opened = self._open_checkout_window(checkout_url)
        self._checkout_pending = bool(opened)
        self.checkout_amount_cents_override = None
        self.checkout_package_name_override = ""

        if opened:
            # Start polling for payment result
            if self._payment_poll_id is not None:
                self.after_cancel(self._payment_poll_id)
            self._payment_poll_id = self.after(600, self._poll_payment_result)
            return True
        return False

    def _cancel_payment_poll(self) -> None:
        """Cancel any pending payment poll and clean up result server."""
        if self._payment_poll_id is not None:
            try:
                self.after_cancel(self._payment_poll_id)
            except Exception:
                pass
            self._payment_poll_id = None
        if self._payment_result_server is not None:
            self._payment_result_server.stop()
            self._payment_result_server = None

    def _poll_payment_result(self) -> None:
        """Polls the local payment result server queue every 500ms (runs in main Tkinter thread)."""
        server = self._payment_result_server
        if server is None or not self._checkout_pending:
            self._payment_poll_id = None
            return

        try:
            result = server.result_queue.get_nowait()
        except Empty:
            # Nothing yet — reschedule
            self._payment_poll_id = self.after(500, self._poll_payment_result)
            return

        # Got a result — clean up server
        self._payment_poll_id = None
        server.stop()
        self._payment_result_server = None

        status = result.get("status", "")
        if status == "cancel":
            self._checkout_pending = False
            self.billing_status_var.set("Checkout cancelled. No payment was made.")
            self.log_queue.put("[INFO] Checkout cancelled by user.")
            self._record_telemetry_event_async("checkout_cancelled", {"outcome": "cancelled"})
            return

        if status == "success":
            session_id = result.get("session_id", "").strip()
            if not session_id:
                # Fallback: use the stored session ID from when the session was created
                session_id = self.checkout_session_var.get().strip()
            self.billing_status_var.set("Payment received — confirming credits, please wait...")
            self.log_queue.put(f"[INFO] Payment success received for session: {session_id}")

            def _confirm_worker() -> None:
                try:
                    data = self.billing_backend.confirm_checkout_session(session_id)
                    self.after(0, lambda: self._on_payment_confirmed(data))
                except Exception as exc:
                    self.log_queue.put("[ERROR] Auto-confirm exception details:\n" + traceback.format_exc())
                    self.after(0, lambda _e=exc: self._on_payment_confirm_failed(str(_e)))

            threading.Thread(target=_confirm_worker, name="confirm-payment", daemon=True).start()

    def _on_payment_confirmed(self, data: dict) -> None:
        """Called in main thread after auto-confirm succeeds."""
        self._checkout_pending = False
        credited = int(data.get("credited_credits", 0) or data.get("purchased_credits", 0) or 0)
        already_processed = bool(data.get("already_processed", False))
        pro_active = bool(data.get("pro_active", False) or data.get("entitlement") == "pro_lifetime")
        token = self.billing_token_var.get().strip()
        self._save_billing_state()
        self._refresh_billing_status(silent=True)

        if pro_active:
            msg = "Payment confirmed. PixelForge AI Pro is active."
        else:
            msg = f"Payment confirmed. {credited} credits added." if not already_processed else "Payment confirmed (already processed)."
        self.log_queue.put(f"[INFO] {msg}")
        self.billing_status_var.set(msg)

        parent = self.billing_window if self.billing_window and self.billing_window.winfo_exists() else self
        messagebox.showinfo(
            "Payment Complete",
            (
                "Payment successful!\n\nPixelForge AI Pro is active with unlimited local renders on this device."
                if pro_active
                else f"Payment successful!\n\n{credited} credit{'s' if credited != 1 else ''} have been added to your account.\n\nYou can now start processing videos."
            ),
            parent=parent,
        )

        should_prompt_email = False
        if self._use_embedded_billing() and (not already_processed) and credited > 0 and token:
            try:
                status = self.billing_backend.get_status(token)
                should_prompt_email = not bool(status.get("email_linked", False))
            except Exception:
                # Fallback to prompting if status fetch fails.
                should_prompt_email = True

        if should_prompt_email:
            self._backup_email_prompt_shown_this_session = True
            self._backup_email_prompt_active = True
            try:
                self._prompt_email_backup_after_purchase(trigger="purchase")
            finally:
                self._backup_email_prompt_active = False

    def _on_payment_confirm_failed(self, error: str) -> None:
        """Called in main thread when auto-confirm network call fails."""
        self._checkout_pending = False
        self.billing_status_var.set(f"Auto-confirm failed: {error}")
        self.log_queue.put(f"[ERROR] Auto-confirm failed: {error!r}")
        parent = self.billing_window if self.billing_window and self.billing_window.winfo_exists() else self
        messagebox.showwarning(
            "Confirm Failed",
            f"Payment may have gone through, but auto-confirm failed:\n\n{error}\n\n"
            "Your session ID is saved. Use 'Confirm Payment' in the billing tab to retry.",
            parent=parent,
        )

    def _confirm_checkout(self) -> None:
        """Manual fallback confirm — useful if auto-confirm failed or user closed checkout early."""
        session_id = self.checkout_session_var.get().strip()
        if not session_id:
            messagebox.showwarning("Session Required", "Paste or generate a checkout session ID first.")
            return

        try:
            data = self.billing_backend.confirm_checkout_session(session_id)
        except Exception as exc:
            err = str(exc)
            self.billing_status_var.set(f"Confirm failed: {err}")
            self.log_queue.put(f"[ERROR] Confirm failed: {err}")
            return

        self._checkout_pending = False

        credited = int(data.get("credited_credits", 0) or data.get("purchased_credits", 0) or 0)
        already_processed = bool(data.get("already_processed", False))
        token = self.billing_token_var.get().strip()
        if already_processed:
            msg = f"Payment already processed earlier. Session: {session_id}"
        else:
            msg = f"Payment confirmed. Credits added: {credited}. Session: {session_id}"

        self.billing_status_var.set(msg)
        self.log_queue.put(f"[INFO] {msg}")
        self._save_billing_state()
        self._refresh_billing_status(silent=True)

        parent = self.billing_window if self.billing_window and self.billing_window.winfo_exists() else self
        if already_processed:
            messagebox.showinfo(
                "Payment Already Applied",
                "This payment session was already processed earlier.\n\nNo additional credits were added.",
                parent=parent,
            )
        else:
            messagebox.showinfo(
                "Payment Complete",
                f"Payment successful!\n\n{credited} credit{'s' if credited != 1 else ''} have been added to your account.",
                parent=parent,
            )

        should_prompt_email = False
        if self._use_embedded_billing() and (not already_processed) and credited > 0 and token:
            try:
                status = self.billing_backend.get_status(token)
                should_prompt_email = not bool(status.get("email_linked", False))
            except Exception:
                should_prompt_email = True

        if should_prompt_email:
            self._backup_email_prompt_shown_this_session = True
            self._backup_email_prompt_active = True
            try:
                self._prompt_email_backup_after_purchase(trigger="purchase")
            finally:
                self._backup_email_prompt_active = False

    def _prompt_email_backup_after_purchase(self, trigger: str = "purchase") -> None:
        parent_window = self.billing_window if self.billing_window and self.billing_window.winfo_exists() else self
        default_email = self.recovery_email_var.get().strip()
        if trigger == "purchase":
            prompt_text = "Payment succeeded. Enter your email to back up your access code for account restore:"
        else:
            prompt_text = (
                "You have more than 10 credits and no backup email linked yet. "
                "Enter your email to back up your access code:"
            )

        while True:
            email = simpledialog.askstring(
                "Email Backup",
                prompt_text,
                initialvalue=default_email,
                parent=parent_window,
            )
            if email is None:
                if trigger == "purchase":
                    self.billing_status_var.set(
                        "Purchase confirmed. You can link recovery email later from Buy Credits > Account Recovery."
                    )
                else:
                    self.billing_status_var.set(
                        "Backup email skipped for this session. You can link it later from Buy Credits > Account Recovery."
                    )
                self.log_queue.put(f"[INFO] User skipped backup email prompt ({trigger}).")
                return

            normalized = self._normalize_email(email)
            if not normalized:
                messagebox.showwarning(
                    "Email Required",
                    "Email was empty. Enter a valid email or Cancel to skip for now.",
                    parent=parent_window,
                )
                default_email = ""
                continue

            self.recovery_email_var.set(normalized)
            linked, link_msg = self._link_email_to_current_token(email_override=normalized, show_feedback=False)
            if not linked:
                messagebox.showwarning("Email Link Failed", link_msg, parent=parent_window)
                self.log_queue.put(f"[WARN] Could not link backup email {normalized}: {link_msg}")
                default_email = normalized
                continue

            token = self.billing_token_var.get().strip()
            if not token or not is_valid_paid_access_token(token):
                self.log_queue.put("[WARN] Purchase succeeded but no valid token was available for backup email send.")
                return

            ok, msg = self._send_recovery_email(normalized, token)
            if ok:
                if trigger == "purchase":
                    self.billing_status_var.set(f"Purchase confirmed. Backup email sent to {normalized}.")
                else:
                    self.billing_status_var.set(f"Backup email sent to {normalized}.")
                self.log_queue.put(f"[INFO] Access code backup email sent to {normalized}.")
                messagebox.showinfo(
                    "Backup Email Sent",
                    "Access code backup email sent successfully. Keep this email for account restore.",
                    parent=parent_window,
                )
            else:
                if "SMTP is not configured" in msg:
                    setup_now = messagebox.askyesno(
                        "SMTP Not Configured",
                        "Email is linked, but SMTP is not configured yet.\n\n"
                        "Would you like to configure SMTP now and retry sending the backup email?",
                        parent=parent_window,
                    )
                    if setup_now:
                        saved = self._open_smtp_setup_dialog()
                        if saved:
                            retry_ok, retry_msg = self._send_recovery_email(normalized, token)
                            if retry_ok:
                                if trigger == "purchase":
                                    self.billing_status_var.set(f"Purchase confirmed. Backup email sent to {normalized}.")
                                else:
                                    self.billing_status_var.set(f"Backup email sent to {normalized}.")
                                self.log_queue.put(f"[INFO] Access code backup email sent to {normalized} after SMTP setup.")
                                messagebox.showinfo(
                                    "Backup Email Sent",
                                    "SMTP was configured and your backup email was sent successfully.",
                                    parent=parent_window,
                                )
                                return
                            self.log_queue.put(f"[WARN] SMTP configured but backup send still failed: {retry_msg}")
                            messagebox.showwarning(
                                "Backup Email Failed",
                                f"SMTP was configured, but sending still failed:\n\n{retry_msg}",
                                parent=parent_window,
                            )
                            return

                    if trigger == "purchase":
                        self.billing_status_var.set(
                            "Purchase confirmed. Email linked successfully. SMTP is not configured yet, so backup email was skipped."
                        )
                        info_text = (
                            "Payment is confirmed and your email is linked.\n\n"
                            "SMTP is not configured yet, so backup email was skipped for now.\n"
                            "Set V11B_SMTP_* vars to enable automatic email sending."
                        )
                    else:
                        self.billing_status_var.set(
                            "Email linked successfully. SMTP is not configured yet, so backup email was skipped."
                        )
                        info_text = (
                            "Your email is linked successfully.\n\n"
                            "SMTP is not configured yet, so backup email was skipped for now.\n"
                            "Set V11B_SMTP_* vars to enable automatic email sending."
                        )
                    self.log_queue.put("[INFO] Email linked; SMTP not configured so backup send was skipped.")
                    messagebox.showinfo(
                        "Email Linked",
                        info_text,
                        parent=parent_window,
                    )
                else:
                    self.billing_status_var.set(f"Purchase confirmed. Email linked, but backup send failed: {msg}")
                    self.log_queue.put(f"[WARN] {msg}")
                    messagebox.showwarning(
                        "Backup Email Failed",
                        f"Payment is confirmed and email is linked, but sending failed:\n\n{msg}",
                        parent=parent_window,
                    )
            return

    def _set_selected_button_group(self, buttons: dict[str, ttk.Button], selected_name: str) -> None:
        for name, btn in buttons.items():
            if name == selected_name:
                btn.configure(style="ProfileSelected.TButton")
            else:
                btn.configure(style="Profile.TButton")

    def _clear_advanced_overrides_for_profile_selection(self) -> None:
        if self.advanced_window and self.advanced_window.winfo_exists():
            self._close_advanced_options_window(apply_changes=False)
        if not self.advanced_overrides_active:
            return
        self.advanced_overrides_active = False
        self.log_queue.put("[INFO] Profile defaults restored. Previous advanced overrides were cleared.")

    def _set_selected_speed_profile(self, profile_name: str, apply: bool = True) -> None:
        if apply:
            self._clear_advanced_overrides_for_profile_selection()
        self.selected_speed_profile = profile_name
        self._set_selected_button_group(self.speed_profile_buttons, profile_name)
        if apply:
            self._apply_combined_profile()

    def _set_selected_upscaling_profile(self, profile_name: str, apply: bool = True) -> None:
        if apply:
            self._clear_advanced_overrides_for_profile_selection()
        self.selected_upscaling_profile = profile_name
        self._set_selected_button_group(self.upscaling_profile_buttons, profile_name)
        if apply:
            self._apply_combined_profile()

    def _apply_combined_profile(self) -> None:
        speed_name = self.selected_speed_profile
        upscaling_name = self.selected_upscaling_profile
        preset = get_profile_preset(speed_name, upscaling_name)
        variable_map = {
            "model": self.model_var,
            "scale": self.scale_var,
            "image_format": self.image_format_var,
            "denoise": self.denoise_var,
            "enable_color": self.enable_color_var,
            "vibrance": self.vibrance_var,
            "contrast": self.contrast_var,
            "brightness": self.brightness_var,
            "saturation": self.saturation_var,
            "gamma": self.gamma_var,
            "enable_sharpen": self.enable_sharpen_var,
            "cas_strength": self.cas_strength_var,
            "unsharp1": self.unsharp1_var,
            "unsharp2": self.unsharp2_var,
            "auto_deinterlace": self.auto_deinterlace_var,
            "apply_final_scale": self.apply_final_scale_var,
            "crf": self.crf_var,
            "encode_preset": self.encode_preset_var,
            "rife_model": self.rife_model_var,
            "nvidia_vsr_mode": self.nvidia_vsr_mode_var,
        }
        for setting_name, setting_value in preset.items():
            variable = variable_map.get(setting_name)
            if variable is not None:
                variable.set(setting_value)

        self._apply_cached_precision_guard()

        self._refresh_auto_thread_recommendation()
        self._apply_output_target()
        self._sync_display_from_model()
        self._sync_rife_display_from_model()
        self._update_profile_summary()
        speed_label = {
            "fast": "Fast Preview",
            "balanced": "Balanced",
            "quality": "Max Detail",
            "nvidia": "NVIDIA RTX",
        }.get(speed_name, speed_name)
        upscaling_label = {
            "live": "People / camera",
            "animation": "Anime / game",
            "restore": "Old / noisy",
        }.get(upscaling_name, upscaling_name)
        self._sync_target_fps_to_source_if_needed()
        self.estimate_var.set(f"Profile set: {speed_label} + {upscaling_label}.")
        # Explicitly schedule a compare re-render so it always fires when a profile
        # is applied — even if all var values happened to already match.
        self._invalidate_compare_cache()
        self._schedule_auto_compare(delay_ms=800)

    def _maybe_show_first_run_content_picker(self) -> None:
        """Content type is chosen on the main screen; skip the startup modal."""
        marker = self.app_data_dir / "pixelforge_content_picker_seen"
        if not marker.exists():
            try:
                marker.write_text("main_ui", encoding="utf-8")
            except Exception:
                pass

    def _pct_for_frame_index(self, index: int | None = None) -> float:
        idx = int(self.compare_frame_index_var.get()) if index is None else int(index)
        idx = max(0, min(len(self.filmstrip_pcts) - 1, idx))
        return float(self.filmstrip_pcts[idx])

    def _index_for_frame_pct(self, pct: float) -> int:
        nearest = min(self.filmstrip_pcts, key=lambda p: abs(float(p) - float(pct)))
        return list(self.filmstrip_pcts).index(nearest)

    def _update_compare_frame_label(self) -> None:
        idx = int(self.compare_frame_index_var.get())
        idx = max(0, min(len(self.filmstrip_pcts) - 1, idx))
        pct = self._pct_for_frame_index(idx)
        self.compare_frame_label_var.set(f"Sample {idx + 1} of {len(self.filmstrip_pcts)}")

        frame_number = self.filmstrip_frame_numbers.get(float(pct))
        if frame_number:
            total = f" of {self.filmstrip_total_frames:,}" if self.filmstrip_total_frames else ""
            self.compare_frame_label_var.set(f"Frame {frame_number:,}{total} · sample {idx + 1} of 3")
        else:
            self.compare_frame_label_var.set(f"Sample {idx + 1} of {len(self.filmstrip_pcts)}")

    def _compare_settings_fingerprint(self) -> str:
        source_path = Path(self.input_video_var.get().strip())
        try:
            source_stamp = f"{source_path.resolve()}:{source_path.stat().st_size}:{source_path.stat().st_mtime_ns}"
        except OSError:
            source_stamp = str(source_path)
        return "|".join(
            [
                source_stamp,
                str(self.model_var.get()),
                str(self.scale_var.get()),
                str(self.image_format_var.get()),
                str(self.denoise_var.get()),
                str(self.enable_color_var.get()),
                str(self.vibrance_var.get()),
                str(self.contrast_var.get()),
                str(self.brightness_var.get()),
                str(self.saturation_var.get()),
                str(self.gamma_var.get()),
                str(self.enable_sharpen_var.get()),
                str(self.auto_deinterlace_var.get()),
                str(self.cas_strength_var.get()),
                str(self.unsharp1_var.get()),
                str(self.unsharp2_var.get()),
                str(self.apply_final_scale_var.get()),
                str(self.target_width_var.get()),
                str(self.target_height_var.get()),
                str(self.start_time_var.get()),
                str(self.clip_duration_var.get()),
                str(self.preview_crop_mode_var.get()),
                f"crop={self.preview_crop_center[0]:.4f},{self.preview_crop_center[1]:.4f}",
            ]
        )

    def _compare_cache_key_for_pct(self, pct: float) -> str:
        return f"{self._compare_settings_fingerprint()}|pct={float(pct):.1f}"

    def _invalidate_compare_cache(self) -> None:
        self._compare_cache.clear()
        self._compare_cache_key = None

    def _apply_cached_compare_if_available(self, pct: float) -> bool:
        key = self._compare_cache_key_for_pct(pct)
        cached = self._compare_cache.get(key)
        if cached is None and PIL_AVAILABLE:
            disk_root = Path(tempfile.gettempdir()) / "pixelforge_compare_cache" / hashlib.sha256(key.encode("utf-8")).hexdigest()
            before_path = disk_root / "before.png"
            after_path = disk_root / "after.png"
            if before_path.is_file() and after_path.is_file():
                try:
                    cached = (Image.open(before_path).convert("RGB"), Image.open(after_path).convert("RGB"))
                    self._compare_cache[key] = cached
                except Exception:
                    cached = None
        if cached is None:
            return False
        before_img, after_img = cached
        self._set_compare_images(before_img.copy(), after_img.copy())
        self.compare_honesty_var.set(
            "Cached AI preview — drag the cyan line to compare."
        )
        self.preview_progress_var.set(100.0)
        self.preview_status_var.set("Cached preview ready instantly.")
        self._set_preview_cancel_enabled(False)
        return True

    def _set_preview_cancel_enabled(self, enabled: bool) -> None:
        button = self.preview_cancel_button
        if button is None or not button.winfo_exists():
            return
        button.configure(state=tk.NORMAL if enabled else tk.DISABLED)

    def _cancel_preview(self) -> None:
        self.preview_cancel_event.set()
        self._set_preview_cancel_enabled(False)
        process = self.preview_current_process
        if process is not None and process.poll() is None:
            try:
                process.terminate()
            except Exception:
                pass
        self.preview_status_var.set("Canceling preview…")

    def _preview_crop_changed(self) -> None:
        self._invalidate_compare_cache()
        pct = float(self.compare_frame_pct_var.get())
        source = self.filmstrip_source_images.get(pct)
        if source is not None:
            self._show_source_preview_only(source)
        self._schedule_auto_compare(delay_ms=250)

    def _preview_crop_box(
        self,
        image: Image.Image,
        center: tuple[float, float] | None = None,
        crop_mode: str | None = None,
    ) -> tuple[int, int, int, int]:
        width, height = image.size
        if (crop_mode or self.preview_crop_mode_var.get()) == "Full frame":
            return (0, 0, width, height)
        center_x, center_y = center or self.preview_crop_center
        if width >= height:
            crop_width = min(width, 768)
            crop_height = min(height, 432)
        else:
            crop_width = min(width, 432)
            crop_height = min(height, 768)
        x0 = max(0, min(width - crop_width, int((center_x * width) - (crop_width / 2))))
        y0 = max(0, min(height - crop_height, int((center_y * height) - (crop_height / 2))))
        return (x0, y0, x0 + crop_width, y0 + crop_height)

    def _run_preview_command(self, cmd: list[str], cancel_event: threading.Event) -> None:
        if cancel_event.is_set():
            raise RuntimeError("Preview canceled by user")
        process = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, creationflags=_NO_WINDOW)
        self.preview_current_process = process
        try:
            while process.poll() is None:
                if cancel_event.wait(0.05):
                    process.terminate()
                    process.wait(timeout=3)
                    raise RuntimeError("Preview canceled by user")
            if process.returncode != 0:
                detail = (process.stderr.read() if process.stderr else b"").decode("utf-8", errors="replace")[-1200:]
                raise RuntimeError(f"Preview command failed ({process.returncode}): {detail}")
        finally:
            if self.preview_current_process is process:
                self.preview_current_process = None

    def _on_frame_slider_drag(self, raw: str) -> None:
        """While dragging: only swap the source preview — never kick off AI upscale."""
        try:
            idx = int(round(float(raw)))
        except Exception:
            return
        idx = max(0, min(len(self.filmstrip_pcts) - 1, idx))
        if int(self.compare_frame_index_var.get()) != idx:
            self.compare_frame_index_var.set(idx)
        pct = self._pct_for_frame_index(idx)
        self.compare_frame_pct_var.set(pct)
        self._update_compare_frame_label()
        if self._apply_cached_compare_if_available(pct):
            return
        source = self.filmstrip_source_images.get(float(pct))
        if source is not None:
            self._show_source_preview_only(source)

    def _on_frame_slider_release(self) -> None:
        """AI compare only after the user finishes sliding."""
        self._on_compare_frame_index_changed(regenerate=True)

    def _on_compare_frame_index_changed(self, _value: float | None = None, regenerate: bool = True) -> None:
        idx = int(round(float(self.compare_frame_index_var.get())))
        idx = max(0, min(len(self.filmstrip_pcts) - 1, idx))
        if int(self.compare_frame_index_var.get()) != idx:
            self.compare_frame_index_var.set(idx)
        pct = self._pct_for_frame_index(idx)
        self.compare_frame_pct_var.set(pct)
        self._update_compare_frame_label()
        if self._apply_cached_compare_if_available(pct):
            return
        source = self.filmstrip_source_images.get(float(pct))
        if source is not None:
            self._show_source_preview_only(source)
        if regenerate:
            self._schedule_auto_compare(delay_ms=650)

    def _select_filmstrip_pct(self, pct: float, regenerate: bool = True) -> None:
        idx = self._index_for_frame_pct(pct)
        for index, button in enumerate(self.filmstrip_buttons):
            button.configure(style="ProfileSelected.TButton" if index == idx else "Profile.TButton")
        self.compare_frame_index_var.set(idx)
        self.compare_frame_pct_var.set(float(self.filmstrip_pcts[idx]))
        self._update_compare_frame_label()
        target_pct = float(self.filmstrip_pcts[idx])
        if self._apply_cached_compare_if_available(target_pct):
            return
        source = self.filmstrip_source_images.get(target_pct)
        if source is not None:
            self._show_source_preview_only(source)
        if regenerate:
            self._schedule_auto_compare(delay_ms=400)

    def _show_source_preview_only(self, image: Image.Image) -> None:
        if not PIL_AVAILABLE or image is None:
            return
        self.compare_before_pil = None
        self.compare_after_pil = None
        self._source_preview_pil = image
        self._redraw_compare_canvas()

    def _schedule_filmstrip_extract(self, delay_ms: int = 250) -> None:
        if self._filmstrip_after_id:
            self.after_cancel(self._filmstrip_after_id)
        self._filmstrip_after_id = self.after(delay_ms, lambda: self._extract_filmstrip_frames(silent=True))

    def _set_selected_profile(self, profile_name: str) -> None:
        # Backward-compatible shim for older calls.
        if profile_name in self.speed_profile_buttons:
            self._set_selected_speed_profile(profile_name)
        elif profile_name in self.upscaling_profile_buttons:
            self._set_selected_upscaling_profile(profile_name)

    def _schedule_auto_estimate(self, delay_ms: int = 350) -> None:
        if self._estimate_after_id:
            self.after_cancel(self._estimate_after_id)
        self._estimate_after_id = self.after(delay_ms, lambda: self._estimate_time(silent=True))

    def _handle_interpolation_toggle(self) -> None:
        self._normalize_interpolation_choice(show_feedback=True)
        self._sync_target_fps_to_source_if_needed()
        if self.enable_interpolation_var.get() and int(self.target_fps_var.get()) == 60:
            self.frame_rate_target_var.set("Smooth 60 FPS")
        elif not self.enable_interpolation_var.get():
            self.frame_rate_target_var.set("Keep source")
        self._schedule_auto_estimate()

    def _register_auto_estimate_watchers(self) -> None:
        watched_vars = [
            self.model_var,
            self.scale_var,
            self.image_format_var,
            self.threads_var,
            self.start_time_var,
            self.clip_duration_var,
            self.denoise_var,
            self.enable_color_var,
            self.vibrance_var,
            self.contrast_var,
            self.brightness_var,
            self.saturation_var,
            self.gamma_var,
            self.enable_sharpen_var,
            self.cas_strength_var,
            self.unsharp1_var,
            self.unsharp2_var,
            self.enable_interpolation_var,
            self.auto_deinterlace_var,
            self.protect_high_bit_precision_var,
            self.target_fps_var,
            self.apply_final_scale_var,
            self.target_width_var,
            self.target_height_var,
            self.crf_var,
            self.encode_preset_var,
            self.video_codec_var,
            self.prefer_hardware_encode_var,
            self.preserve_media_var,
            self.chunk_size_var,
            self.include_audio_var,
        ]
        for var in watched_vars:
            var.trace_add("write", lambda *_args: self._schedule_auto_estimate())
        self.scale_var.trace_add("write", lambda *_args: self._sync_target_dimensions_from_source())
        self.enable_interpolation_var.trace_add("write", lambda *_args: self._handle_interpolation_toggle())

    def _auto_prepare_after_input(self) -> None:
        self.log_queue.put("[INFO] New input selected. Building filmstrip, estimate, and compare preview...")
        candidate = self.input_video_var.get().strip()
        self._current_media_properties = None
        self._current_media_properties_path = ""
        self.quality_guard_notice_var.set("Analyzing source quality safeguards...")
        if candidate and not PipelineRunner.is_image_input(Path(candidate)):
            threading.Thread(
                target=self._source_quality_worker,
                args=(Path(candidate),),
                daemon=True,
                name="pixelforge-source-quality",
            ).start()
        else:
            self.quality_guard_notice_var.set("")
        self.after(120, lambda: self._estimate_time(silent=True))
        self.after(180, lambda: self._schedule_filmstrip_extract(delay_ms=50))

    def _source_quality_worker(self, input_path: Path) -> None:
        try:
            properties = probe_media(input_path)
        except Exception as exc:
            self.log_queue.put(f"[WARN] Source quality analysis unavailable: {exc}")
            self.after(0, lambda: self.quality_guard_notice_var.set("Source quality analysis unavailable; preview before rendering."))
            return
        self.after(0, lambda: self._apply_source_quality_guard(input_path, properties))

    def _quality_assessment(self, properties):
        return assess_quality(
            properties,
            model_key=self.model_var.get().strip(),
            content_name=self.selected_upscaling_profile,
            target_width=int(self.target_width_var.get()),
            target_height=int(self.target_height_var.get()),
        )

    def _apply_source_quality_guard(self, input_path: Path, properties) -> None:
        if self.input_video_var.get().strip() != str(input_path):
            return
        self._current_media_properties = properties
        self._current_media_properties_path = str(input_path)
        assessment = self._quality_assessment(properties)
        routed = False
        if (
            self.protect_high_bit_precision_var.get()
            and assessment.precision_model
            and assessment.precision_scale
        ):
            self.model_var.set(assessment.precision_model)
            self.scale_var.set(assessment.precision_scale)
            self._sync_display_from_model()
            routed = True

        notices = list(assessment.notices)
        if routed:
            notices[0] = (
                f"HDR/10-bit precision guard selected {assessment.precision_model}; "
                "the bundled NCNN engines would quantize AI inference to 8-bit."
            )
            self.log_queue.put(f"[INFO] {notices[0]}")
        for notice in notices[1 if routed else 0:]:
            self.log_queue.put(f"[WARN] {notice}")
        self.quality_guard_notice_var.set("Quality guard: " + " ".join(notices) if notices else "Quality guard: source path is safe.")
        self._update_profile_summary()
        if routed:
            self._invalidate_compare_cache()
            self._schedule_auto_compare(delay_ms=350)

    def _apply_cached_precision_guard(self) -> None:
        candidate = self.input_video_var.get().strip()
        if (
            not candidate
            or not self.protect_high_bit_precision_var.get()
            or self._current_media_properties is None
            or self._current_media_properties_path != candidate
        ):
            return
        assessment = self._quality_assessment(self._current_media_properties)
        if assessment.precision_model and assessment.precision_scale:
            self.model_var.set(assessment.precision_model)
            self.scale_var.set(assessment.precision_scale)
            self._sync_display_from_model()

    def _pick_output(self) -> None:
        file_path = filedialog.asksaveasfilename(
            title="Select output media",
            defaultextension=".mp4",
            filetypes=[
                ("MP4 video", "*.mp4"),
                ("Matroska video (best stream preservation)", "*.mkv"),
                ("QuickTime / ProRes", "*.mov"),
                ("Images", "*.png *.jpg *.jpeg *.webp *.tif *.tiff"),
                ("All files", "*.*"),
            ],
        )
        if file_path:
            self.output_video_var.set(file_path)

    @staticmethod
    def _safe_name(value: str) -> str:
        return "".join(ch for ch in value if ch.isalnum() or ch in ("-", "_")) or "preview"

    @staticmethod
    def _even_dimension(value: int) -> int:
        rounded = max(2, int(value))
        return rounded if rounded % 2 == 0 else rounded + 1

    def _sync_target_dimensions_from_source(self, input_path: str | Path | None = None) -> None:
        candidate = str(input_path or self.input_video_var.get()).strip()
        if not candidate:
            return
        path = Path(candidate)
        if not path.exists():
            return
        try:
            width = int(PipelineRunner._ffprobe_value(path, "width") or 0)
            height = int(PipelineRunner._ffprobe_value(path, "height") or 0)
        except Exception:
            return
        if width <= 0 or height <= 0:
            return
        self._apply_output_target(source_width=width, source_height=height)

    def _apply_output_target(self, source_width: int | None = None, source_height: int | None = None) -> None:
        """Translate the customer-facing deliverable into final pipeline dimensions."""
        width = int(source_width or 0)
        height = int(source_height or 0)
        if width <= 0 or height <= 0:
            candidate = self.input_video_var.get().strip()
            if not candidate or not Path(candidate).exists():
                return
            try:
                width = int(PipelineRunner._ffprobe_value(Path(candidate), "width") or 0)
                height = int(PipelineRunner._ffprobe_value(Path(candidate), "height") or 0)
            except Exception:
                return
        try:
            target_width, target_height = target_dimensions(width, height, self.output_target_var.get())
        except ValueError:
            return
        self.target_width_var.set(target_width)
        self.target_height_var.set(target_height)
        self.apply_final_scale_var.set(True)
        self.preserve_aspect_ratio_var.set(False)
        self._update_profile_summary()
        self._invalidate_compare_cache()
        self._schedule_auto_compare(delay_ms=500)

    def _update_profile_summary(self) -> None:
        speed_label = {
            "fast": "Fast Preview",
            "balanced": "Balanced",
            "quality": "Max Detail",
            "nvidia": "NVIDIA RTX",
        }.get(self.selected_speed_profile, self.selected_speed_profile)
        upscaling_label = {
            "live": "People / camera",
            "animation": "Anime / game",
            "restore": "Old / noisy",
        }.get(self.selected_upscaling_profile, self.selected_upscaling_profile)
        model_label = MODEL_KEY_TO_LABEL.get(self.model_var.get().strip(), self.model_var.get().strip())
        target_label = self.output_target_var.get().strip() or "Same resolution"
        if self.apply_final_scale_var.get():
            output_dims = f"{target_label} {int(self.target_width_var.get())}x{int(self.target_height_var.get())}"
        else:
            output_dims = target_label
        interp = "60 FPS (RIFE)" if self.enable_interpolation_var.get() and self.target_fps_var.get() == 60 else "source FPS"
        self.profile_summary_var.set(
            f"Active: {speed_label} · {upscaling_label} · {model_label.split('(')[0].strip()} · "
            f"{output_dims} · {interp}"
        )
        guidance = {
            "live": "For camera footage, people, products, and real-world scenes.",
            "animation": "For animation, line art, anime, and game captures.",
            "restore": "For compressed, noisy, blocky, or older footage.",
        }.get(self.selected_upscaling_profile, "")
        speed_guidance = {
            "fast": "Favors speed for testing.",
            "balanced": "Safest first full run.",
            "quality": "Strongest model stack; substantially slower.",
            "nvidia": "Fastest compatible SDR path; Max Detail is the highest-fidelity path.",
        }.get(self.selected_speed_profile, "")
        self.profile_guidance_var.set(f"{guidance} {speed_guidance}".strip())

    def _sync_rife_model_from_display(self) -> None:
        label = self.rife_model_display_var.get().strip()
        self.rife_model_var.set(RIFE_MODEL_LABEL_TO_KEY.get(label, "rife-v4.25"))

    def _sync_rife_display_from_model(self) -> None:
        key = self.rife_model_var.get().strip()
        self.rife_model_display_var.set(RIFE_MODEL_KEY_TO_LABEL.get(key, RIFE_MODEL_KEY_TO_LABEL["rife-v4.25"]))

    def _sync_model_from_display(self) -> None:
        label = self.model_display_var.get().strip()
        key = MODEL_LABEL_TO_KEY.get(label)
        if key:
            self.model_var.set(key)

    def _sync_display_from_model(self) -> None:
        key = self.model_var.get().strip()
        self.model_display_var.set(MODEL_KEY_TO_LABEL.get(key, MODEL_KEY_TO_LABEL["realesrgan-x4plus"]))

    def _extract_filmstrip_frames(self, silent: bool = False) -> None:
        input_path = self.input_video_var.get().strip()
        if not input_path:
            return
        if not PIL_AVAILABLE:
            if not silent:
                messagebox.showerror("Missing dependency", "Install Pillow to enable filmstrip previews.")
            return
        path = Path(input_path)
        if not path.exists():
            return
        if self.filmstrip_worker_thread and self.filmstrip_worker_thread.is_alive():
            self._filmstrip_regen_pending = True
            return

        self.compare_canvas.delete("placeholder")
        self.preview_progress_var.set(2.0)
        self.preview_status_var.set("Loading three source frames in parallel…")
        self.compare_canvas.create_text(
            260,
            210,
            text="Loading sample frames…",
            fill="#86a6d8",
            font=("Segoe UI", 11),
            tags=("placeholder",),
        )

        self.filmstrip_worker_thread = threading.Thread(
            target=self._extract_filmstrip_worker,
            args=(path, float(self.start_time_var.get()), float(self.clip_duration_var.get())),
            daemon=True,
        )
        self.filmstrip_worker_thread.start()

    def _extract_filmstrip_worker(self, input_path: Path, start_time: float, clip_duration: float) -> None:
        try:
            frame_numbers: dict[float, int] = {}
            total_frames = 1
            if PipelineRunner.is_image_input(input_path):
                image = Image.open(input_path).convert("RGB")
                images = {pct: image.copy() for pct in self.filmstrip_pcts}
                frame_numbers = {float(pct): 1 for pct in self.filmstrip_pcts}
                chosen = 50.0
            else:
                duration = PipelineRunner.get_video_duration(input_path)
                fps = PipelineRunner.get_fps(input_path)
                total_frames = PipelineRunner.get_frame_count(input_path)
                plan = build_compare_timestamp_plan(
                    duration,
                    start_time=start_time,
                    clip_duration=clip_duration,
                    frame_pct=50.0,
                    filmstrip_pcts=self.filmstrip_pcts,
                )
                compare_root = Path(tempfile.gettempdir()) / "pixelforge_compare" / self._safe_name(input_path.stem) / "filmstrip"
                compare_root.mkdir(parents=True, exist_ok=True)
                images = {}
                brightness: dict[float, float] = {}
                for pct, ts in zip(plan.filmstrip_pcts, plan.filmstrip_timestamps):
                    frame_numbers[float(pct)] = min(total_frames, max(1, int(round(ts * fps)) + 1))

                def _extract_one(pct: float, ts: float) -> tuple[float, Image.Image, float]:
                    out_path = compare_root / f"thumb_{int(pct)}.png"
                    cmd = [
                        "ffmpeg",
                        "-y",
                        "-hide_banner",
                        "-loglevel",
                        "error",
                        "-ss",
                        str(max(0.0, ts)),
                        "-i",
                        str(input_path),
                        "-frames:v",
                        "1",
                        str(out_path),
                    ]
                    subprocess.run(cmd, check=True, creationflags=_NO_WINDOW)
                    with Image.open(out_path) as loaded:
                        img = loaded.convert("RGB")
                    return float(pct), img, mean_luma(img)

                with ThreadPoolExecutor(max_workers=3, thread_name_prefix="pixelforge-filmstrip") as pool:
                    futures = [
                        pool.submit(_extract_one, float(pct), float(ts))
                        for pct, ts in zip(plan.filmstrip_pcts, plan.filmstrip_timestamps)
                    ]
                    for completed, future in enumerate(as_completed(futures), start=1):
                        pct, img, luma = future.result()
                        images[pct] = img
                        brightness[pct] = luma
                        progress = 5.0 + (completed / len(futures) * 35.0)
                        self.after(0, lambda value=progress: self.preview_progress_var.set(value))
                chosen = pick_default_filmstrip_pct(brightness, candidates=self.filmstrip_pcts, preferred=50.0)

            self.after(0, lambda: self._apply_filmstrip_images(images, chosen, frame_numbers, total_frames))
        except Exception as exc:
            self.log_queue.put(f"[ERROR] Filmstrip extract failed: {exc}")
            self.after(0, self._reset_filmstrip_placeholders)
        finally:
            if self._filmstrip_regen_pending:
                self._filmstrip_regen_pending = False
                self.after(150, lambda: self._extract_filmstrip_frames(silent=True))

    def _reset_filmstrip_placeholders(self) -> None:
        self.filmstrip_source_images.clear()
        self.filmstrip_frame_numbers.clear()
        self.filmstrip_total_frames = 0
        self.preview_progress_var.set(0.0)
        self.preview_status_var.set("Could not load the three source frames.")
        for index, button in enumerate(self.filmstrip_buttons):
            self.filmstrip_button_photos[index] = None
            button.configure(image="", text=f"Sample {index + 1}\nUnavailable", style="Profile.TButton")
        self._source_preview_pil = None
        self.compare_canvas.delete("all")
        self.compare_canvas.create_text(
            260,
            210,
            text="Could not load sample frames.",
            fill="#86a6d8",
            font=("Segoe UI", 11),
            tags=("placeholder",),
        )

    def _apply_filmstrip_images(
        self,
        images: dict[float, Image.Image],
        chosen_pct: float,
        frame_numbers: dict[float, int] | None = None,
        total_frames: int = 0,
    ) -> None:
        if not PIL_AVAILABLE:
            return
        self._invalidate_compare_cache()
        self.filmstrip_source_images = {float(k): v for k, v in images.items()}
        self.filmstrip_frame_numbers = dict(frame_numbers or {})
        self.filmstrip_total_frames = int(total_frames)
        for index, pct in enumerate(self.filmstrip_pcts):
            if index >= len(self.filmstrip_buttons):
                break
            source_thumb = self.filmstrip_source_images.get(float(pct))
            if source_thumb is None:
                continue
            thumb = source_thumb.copy()
            thumb.thumbnail((180, 86), RESAMPLE_FILTER)
            photo = ImageTk.PhotoImage(thumb)
            self.filmstrip_button_photos[index] = photo
            number = self.filmstrip_frame_numbers.get(float(pct), index + 1)
            self.filmstrip_buttons[index].configure(image=photo, text=f"Frame {number:,}", compound="top")
        chosen_idx = self._index_for_frame_pct(chosen_pct)
        for index, button in enumerate(self.filmstrip_buttons):
            button.configure(style="ProfileSelected.TButton" if index == chosen_idx else "Profile.TButton")
        self.compare_frame_index_var.set(chosen_idx)
        self.compare_frame_pct_var.set(float(self.filmstrip_pcts[chosen_idx]))
        self._update_compare_frame_label()
        source = self.filmstrip_source_images.get(float(self.filmstrip_pcts[chosen_idx]))
        if source is not None:
            self._show_source_preview_only(source)
        self.compare_canvas.delete("placeholder")
        self.preview_progress_var.set(45.0)
        self.preview_status_var.set("Three source frames ready. Generating selected AI detail crop…")
        frame_list = ", ".join(
            f"{self.filmstrip_frame_numbers.get(float(p), index + 1):,}"
            for index, p in enumerate(self.filmstrip_pcts)
        )
        self.log_queue.put(f"[INFO] Sample frames ready (source frames {frame_list}).")
        self._schedule_auto_compare(delay_ms=250)

    def _generate_compare_frame(self, silent: bool = False) -> None:
        if not self.input_video_var.get().strip():
            return
        if not PIL_AVAILABLE:
            msg = "Install Pillow to enable frame compare: pip install pillow"
            if silent:
                return
            else:
                messagebox.showerror("Missing dependency", msg)
            return

        pct = float(self.compare_frame_pct_var.get())
        if self._apply_cached_compare_if_available(pct):
            return

        if self.compare_worker_thread and self.compare_worker_thread.is_alive():
            self._compare_regen_pending = True
            self.preview_cancel_event.set()
            if not silent:
                self.preview_status_var.set("Updating preview with the new selection…")
            return

        try:
            settings = self._validate_settings()
        except Exception as exc:
            if silent:
                return
            else:
                messagebox.showerror("Invalid settings", str(exc))
            return

        cancel_event = threading.Event()
        self.preview_cancel_event = cancel_event
        crop_mode = self.preview_crop_mode_var.get()
        crop_center = tuple(self.preview_crop_center)
        cache_key = self._compare_cache_key_for_pct(pct)
        self._set_preview_cancel_enabled(True)
        self.preview_progress_var.set(max(45.0, self.preview_progress_var.get()))
        self.preview_status_var.set("Preparing selected AI preview…")
        self.log_queue.put("[INFO] Preparing before/after compare frame...")
        self.compare_worker_thread = threading.Thread(
            target=self._generate_compare_worker,
            args=(settings, crop_mode, crop_center, cancel_event, cache_key),
            daemon=True,
        )
        self.compare_worker_thread.start()

    def _schedule_auto_compare(self, delay_ms: int = 700) -> None:
        self._update_profile_summary()
        self._update_compare_frame_label()
        pct = float(self.compare_frame_pct_var.get())
        if self._apply_cached_compare_if_available(pct):
            return
        if self._compare_after_id:
            self.after_cancel(self._compare_after_id)
        self._compare_after_id = self.after(delay_ms, lambda: self._generate_compare_frame(silent=True))

    def _register_auto_compare_watchers(self) -> None:
        # Only watch vars that have a visible effect on a single frame.
        # Non-visual vars (CRF, encode preset, audio, interpolation, FPS, threads)
        # are intentionally excluded to avoid pointless re-renders.
        watched_vars = [
            self.model_var,
            self.scale_var,
            self.image_format_var,
            self.denoise_var,
            self.enable_color_var,
            self.vibrance_var,
            self.contrast_var,
            self.brightness_var,
            self.saturation_var,
            self.gamma_var,
            self.enable_sharpen_var,
            self.cas_strength_var,
            self.unsharp1_var,
            self.unsharp2_var,
            self.apply_final_scale_var,
            self.target_width_var,
            self.target_height_var,
        ]

        def _on_visual_setting_change(*_args) -> None:
            self._invalidate_compare_cache()
            self._schedule_auto_compare(delay_ms=900)

        for var in watched_vars:
            var.trace_add("write", _on_visual_setting_change)
        for var in (self.start_time_var, self.clip_duration_var):
            var.trace_add("write", lambda *_args: self._schedule_filmstrip_extract(delay_ms=450))

    def _generate_compare_worker(
        self,
        settings: PipelineSettings,
        crop_mode: str,
        crop_center: tuple[float, float],
        cancel_event: threading.Event,
        cache_key: str,
    ) -> None:
        try:
            model_key = settings.model
            onnx_preview_runner: OnnxUpscaler | None = None

            # Select correct binary + build upscale command for the compare frame
            if model_key == NVIDIA_MODEL_KEY:
                worker = discover_nvidia_worker(_APP_DIR, _PERSISTENT_DATA_DIR)
                if worker is None:
                    raise FileNotFoundError("The optional NVIDIA RTX engine pack is not installed")
                exe_label = "NVIDIA RTX VSR Ultra"
                def _build_upscale_cmd(src, dst, scale):
                    with Image.open(src) as preview_source:
                        preview_w, preview_h = preview_source.size
                    preview_scale = 2
                    quality = {
                        "auto-clean": "clean-ultra",
                        "auto-restore": "ultra",
                        "auto-standard": "ultra",
                    }.get(settings.nvidia_vsr_mode, "ultra")
                    return nvidia_worker_command(
                        worker,
                        [
                            "--input-image", str(src),
                            "--output-image", str(dst),
                            "--output-width", str(preview_w * preview_scale),
                            "--output-height", str(preview_h * preview_scale),
                            "--quality", quality,
                        ],
                    )
            elif model_key in RESTORE_CATALOG:
                restore = RESTORE_CATALOG[model_key]
                restore_runner = RestoreUpscaler(
                    _ONNX_MODELS_DIR / restore.filename, restore.scale,
                    tile_size=restore.tile_size, context=restore.context,
                )
                restore_detail = float(settings.restore_detail if settings.restore_detail >= 0 else restore.detail)

                class _RestorePreview:
                    provider = restore_runner.provider

                    @staticmethod
                    def upscale_image(image, cancel_event=None, progress=None):
                        return restore_runner.upscale_image(
                            image, detail=restore_detail, chroma_mix=restore.chroma_mix,
                            cancel_event=cancel_event, progress=progress,
                        )

                onnx_preview_runner = _RestorePreview()
                exe_label = "Fidelity Restore DirectML"
                def _build_upscale_cmd(src, dst, scale):
                    return []
            elif model_key in ONNX_MODEL_CATALOG:
                model = ONNX_MODEL_CATALOG[model_key]
                model_path = _ONNX_MODELS_DIR / model.filename
                onnx_preview_runner = OnnxUpscaler(model_path, model.scale, tile_size=256, context=16)
                exe_label = "SPAN DirectML"
                def _build_upscale_cmd(src, dst, scale):
                    return []
            elif model_key.startswith("realsr-"):
                exe_path = _REALSR_EXE
                exe_label = "RealSR"
                if not exe_path.exists():
                    raise FileNotFoundError(f"realsr-ncnn-vulkan.exe not found (final candidate: {exe_path})")
                realsr_model_name = REALSR_MODEL_NAMES.get(model_key, "models-DF2K")
                if not (_REALSR_MODELS_DIR / realsr_model_name).exists():
                    raise FileNotFoundError(f"RealSR model '{realsr_model_name}' not found inside {_REALSR_MODELS_DIR}")
                def _build_upscale_cmd(src, dst, scale):
                    return [
                        str(exe_path), "-i", str(src), "-o", str(dst),
                        "-m", str(_REALSR_MODELS_DIR / realsr_model_name),
                        "-s", str(scale), "-f", "png", "-j", settings.threads,
                    ]
            elif model_key.startswith("waifu2x-"):
                exe_path = _WAIFU2X_EXE
                exe_label = "Waifu2x"
                if not exe_path.exists():
                    raise FileNotFoundError(f"waifu2x-ncnn-vulkan.exe not found (final candidate: {exe_path})")
                waifu_subdir, waifu_noise = WAIFU2X_MODEL_CONFIGS.get(model_key, ("models-cunet", "3"))
                waifu_model_dir = _WAIFU2X_MODELS_DIR / waifu_subdir
                if not waifu_model_dir.exists():
                    raise FileNotFoundError(f"Waifu2x model subdir '{waifu_subdir}' not found inside {_WAIFU2X_MODELS_DIR}")
                def _build_upscale_cmd(src, dst, scale):
                    waifu_scale = scale if scale in (1, 2, 4, 8, 16, 32) else 2
                    return [
                        str(exe_path), "-i", str(src), "-o", str(dst),
                        "-n", waifu_noise, "-s", str(waifu_scale),
                        "-m", str(waifu_model_dir), "-f", "png", "-j", settings.threads,
                    ]
            elif model_key.startswith("realcugan-"):
                exe_path = _REALCUGAN_EXE
                exe_label = "Real-CUGAN"
                cfg = REALCUGAN_MODEL_CONFIGS.get(model_key)
                if not cfg:
                    raise ValueError(f"Unknown Real-CUGAN model: {model_key}")
                family_dir = _REALCUGAN_MODELS_DIR / f"models-{cfg['family']}"
                if not exe_path.exists():
                    raise FileNotFoundError(f"realcugan-ncnn-vulkan.exe not found (final candidate: {exe_path})")
                if not family_dir.exists():
                    raise FileNotFoundError(f"Real-CUGAN models not found: {family_dir}")
                def _build_upscale_cmd(src, dst, scale):
                    return [
                        str(exe_path), "-i", str(src), "-o", str(dst),
                        "-m", str(family_dir),
                        "-n", str(cfg["noise"]), "-s", str(cfg["scale"]),
                        "-f", "png", "-j", settings.threads,
                    ]
            elif model_key.startswith("srmd-"):
                exe_path = _SRMD_EXE
                exe_label = "SRMD"
                cfg = SRMD_MODEL_CONFIGS.get(model_key)
                if not cfg:
                    raise ValueError(f"Unknown SRMD model: {model_key}")
                if not exe_path.exists():
                    raise FileNotFoundError(f"srmd-ncnn-vulkan.exe not found (final candidate: {exe_path})")
                if not _SRMD_MODELS_DIR.exists():
                    raise FileNotFoundError(f"SRMD models not found: {_SRMD_MODELS_DIR}")
                def _build_upscale_cmd(src, dst, scale):
                    return [
                        str(exe_path), "-i", str(src), "-o", str(dst),
                        "-m", str(_SRMD_MODELS_DIR),
                        "-n", str(cfg["noise"]), "-s", str(cfg["scale"]),
                        "-f", "png", "-j", settings.threads,
                    ]
            else:
                exe_path = _REALESRGAN_EXE
                exe_label = "Real-ESRGAN"
                if not exe_path.exists():
                    raise FileNotFoundError(f"realesrgan-ncnn-vulkan.exe not found (final candidate: {exe_path})")
                if not _REALESRGAN_MODELS_DIR.exists():
                    raise FileNotFoundError(f"Real-ESRGAN models folder not found (final candidate: {_REALESRGAN_MODELS_DIR})")
                def _build_upscale_cmd(src, dst, scale):
                    return [
                        str(exe_path), "-i", str(src), "-o", str(dst),
                        "-m", str(_REALESRGAN_MODELS_DIR), "-n", model_key,
                        "-s", str(scale), "-f", "png", "-j", settings.threads,
                    ]

            compare_root = Path(tempfile.gettempdir()) / "pixelforge_compare_cache" / hashlib.sha256(cache_key.encode("utf-8")).hexdigest()
            compare_root.mkdir(parents=True, exist_ok=True)

            source_frame = compare_root / "source.png"
            before_frame = compare_root / "before.png"
            pre_frame = compare_root / "pre.png"
            upscaled_frame = compare_root / "upscaled.png"
            after_frame = compare_root / "after.png"

            duration = PipelineRunner.get_video_duration(settings.input_video)
            effective_duration = duration
            if settings.start_time > 0:
                effective_duration = max(0.1, duration - settings.start_time)
            if settings.clip_duration > 0:
                effective_duration = min(effective_duration, settings.clip_duration)

            plan = build_compare_timestamp_plan(
                duration,
                start_time=settings.start_time,
                clip_duration=settings.clip_duration,
                frame_pct=float(self.compare_frame_pct_var.get()),
            )
            frame_pct = float(self.compare_frame_pct_var.get())
            reused_source = False
            nearest_pct = min(self.filmstrip_pcts, key=lambda pct: abs(pct - frame_pct)) if self.filmstrip_pcts else frame_pct
            frame_number = self.filmstrip_frame_numbers.get(float(nearest_pct), 0) if self.filmstrip_frame_numbers else 0
            cached = self.filmstrip_source_images.get(float(nearest_pct))
            if cached is not None and abs(frame_pct - float(nearest_pct)) < 0.51:
                cached.convert("RGB").save(source_frame)
                reused_source = True
            else:
                extract_cmd = [
                    "ffmpeg", "-y", "-hide_banner", "-loglevel", "error",
                    "-ss", str(max(0.0, plan.primary_ts)),
                    "-i", str(settings.input_video),
                    "-frames:v", "1",
                    str(source_frame),
                ]
                self._run_preview_command(extract_cmd, cancel_event)
            with Image.open(source_frame) as full_source:
                full_source = full_source.convert("RGB")
                crop_box = self._preview_crop_box(full_source, center=crop_center, crop_mode=crop_mode)
                full_source.crop(crop_box).save(before_frame, format="PNG", compress_level=1)
            self.after(0, lambda: self.preview_progress_var.set(52.0))
            self.after(0, lambda: self.preview_status_var.set(f"Running {exe_label} on the selected crop…"))
            self.log_queue.put(
                f"[INFO] Compare preview uses source frame {frame_number or 'sample'} "
                f"(t={plan.primary_ts:.2f}s"
                f"{', filmstrip cache' if reused_source else ''}). Still preview only — not full video."
            )
            try:
                note = (
                    f"Still preview of source frame {frame_number or 'sample'} (1 of 3) — not the full video. "
                    "Motion interpolation is not shown in still compare."
                )
                self.after(0, lambda n=note: self.compare_honesty_var.set(n))
            except Exception:
                pass

            preview_media_props = None
            if not PipelineRunner.is_image_input(settings.input_video):
                try:
                    preview_media_props = probe_media(settings.input_video)
                except Exception:
                    preview_media_props = None
            preview_runner = PipelineRunner(settings, self.log_queue, self.stop_event)
            source_for_upscale = before_frame
            preview_plan = (
                preview_runner._interlace_plan(settings.input_video, preview_media_props)
                if preview_media_props is not None else {}
            )
            pre_filter = preview_runner._build_pre_filter(preview_media_props)
            if preview_plan.get("active") and preview_plan.get("mc"):
                # Field reconstruction needs the previous frame: decode two frames, keep the second.
                fps = max(1.0, PipelineRunner.get_fps(settings.input_video))
                pair_raw = subprocess.run(
                    ["ffmpeg", "-hide_banner", "-loglevel", "error",
                     "-ss", str(max(0.0, plan.primary_ts - 1.0 / fps)), "-i", str(settings.input_video),
                     "-frames:v", "2", "-vf", preview_runner._interlace_aware_format("rgb24"),
                     "-f", "rawvideo", "-pix_fmt", "rgb24", "pipe:1"],
                    capture_output=True, creationflags=_NO_WINDOW,
                ).stdout
                import numpy as _np

                pw, ph = int(preview_media_props.width), int(preview_media_props.height)
                frame_bytes = pw * ph * 3
                if len(pair_raw) >= frame_bytes:
                    pair = _np.frombuffer(pair_raw[: (len(pair_raw) // frame_bytes) * frame_bytes], _np.uint8)
                    pair = pair.reshape(-1, ph, pw, 3)
                    deinterlacer = preview_runner._make_deinterlacer()
                    fixed = None
                    for rgb in pair[-2:]:
                        fixed = deinterlacer.process(rgb.transpose(2, 0, 1)[[1, 0, 2]])[[1, 0, 2]].transpose(1, 2, 0)
                    full_fixed = Image.fromarray(_np.ascontiguousarray(fixed), mode="RGB")
                    with Image.open(source_frame) as full_source:
                        crop_box = self._preview_crop_box(full_source.convert("RGB"), center=crop_center, crop_mode=crop_mode)
                    full_fixed.crop(crop_box).save(pre_frame, format="PNG", compress_level=1)
                    source_for_upscale = pre_frame
            if pre_filter:
                filtered_frame = compare_root / "pre_filtered.png"
                pre_cmd = [
                    "ffmpeg", "-y", "-hide_banner", "-loglevel", "error",
                    "-i", str(source_for_upscale), "-vf", pre_filter, str(filtered_frame),
                ]
                self._run_preview_command(pre_cmd, cancel_event)
                source_for_upscale = filtered_frame

            if onnx_preview_runner is not None:
                def _onnx_progress(done: int, total: int) -> None:
                    value = 55.0 + ((done / max(1, total)) * 35.0)
                    self.after(0, lambda progress_value=value: self.preview_progress_var.set(progress_value))

                with Image.open(source_for_upscale) as source_image:
                    enhanced_image = onnx_preview_runner.upscale_image(
                        source_image,
                        cancel_event=cancel_event,
                        progress=_onnx_progress,
                    )
                enhanced_image.save(upscaled_frame, format="PNG", compress_level=1)
                self.log_queue.put(f"[INFO] Preview AI provider: {onnx_preview_runner.provider}")
            else:
                upscale_cmd = _build_upscale_cmd(source_for_upscale, upscaled_frame, settings.scale)
                self._run_preview_command(upscale_cmd, cancel_event)
                self.after(0, lambda: self.preview_progress_var.set(90.0))

            post_filter = PipelineRunner(settings, self.log_queue, self.stop_event)._build_post_filter()
            if post_filter:
                post_cmd = [
                    "ffmpeg",
                    "-y",
                    "-hide_banner",
                    "-loglevel",
                    "error",
                    "-i",
                    str(upscaled_frame),
                    "-vf",
                    post_filter,
                    str(after_frame),
                ]
                self._run_preview_command(post_cmd, cancel_event)
            else:
                after_frame.write_bytes(upscaled_frame.read_bytes())

            before_img = Image.open(before_frame).convert("RGB")
            after_img = Image.open(after_frame).convert("RGB")
            self.after(0, lambda: self._set_compare_images(before_img, after_img))
            self.after(0, lambda: self.preview_progress_var.set(100.0))
            self.after(0, lambda: self.preview_status_var.set("AI preview ready. Drag the cyan line to compare."))
            self.log_queue.put("[INFO] Compare frame ready. Drag the separator line to inspect before/after.")
        except Exception as exc:
            if "canceled by user" in str(exc).lower():
                self.log_queue.put("[INFO] Preview generation canceled.")
                self.after(0, lambda: self.preview_status_var.set("Preview canceled."))
            else:
                self.log_queue.put(f"[ERROR] Compare frame error: {exc}")
                self.after(0, lambda: self.preview_status_var.set(f"Preview failed: {exc}"))
                for hint in self._troubleshooting_hints(str(exc)):
                    self.log_queue.put(f"[HINT] {hint}")
        finally:
            if self._compare_regen_pending:
                self._compare_regen_pending = False
                self.after(120, lambda: self._generate_compare_frame(silent=True))
            else:
                self.after(0, lambda: self._set_preview_cancel_enabled(False))

    def _open_large_compare_window(self) -> None:
        if self.compare_window and self.compare_window.winfo_exists():
            self.compare_window.focus_force()
            self._redraw_compare_canvas()
            return

        window = tk.Toplevel(self)
        window.title("Compare View - v11b")
        window.geometry("1280x820")
        window.configure(bg="#0a1220")
        self.compare_window = window

        top = ttk.Frame(window, padding=10, style="Root.TFrame")
        top.pack(fill=BOTH, expand=True)

        controls = ttk.Frame(top, style="Panel.TFrame")
        controls.pack(fill=X)
        ttk.Label(controls, text="Drag the cyan separator on the image", style="Hint.TLabel").pack(side=LEFT)
        for index, pct in enumerate(self.filmstrip_pcts):
            ttk.Button(
                controls,
                text=f"Sample {index + 1}",
                command=lambda p=pct: self._select_filmstrip_pct(p, regenerate=True),
                style="Profile.TButton",
            ).pack(side=LEFT, padx=(8 if index == 0 else 4, 0))
        ttk.Label(controls, textvariable=self.compare_frame_label_var, style="Hint.TLabel").pack(side=LEFT, padx=(8, 0))

        ttk.Button(
            controls,
            text="Toggle Fullscreen",
            command=lambda: window.attributes("-fullscreen", not bool(window.attributes("-fullscreen"))),
        ).pack(side=LEFT)

        canvas = tk.Canvas(
            top,
            bg="#090f1b",
            highlightthickness=1,
            highlightbackground="#355c93",
        )
        canvas.pack(fill=BOTH, expand=True, pady=(8, 0))
        canvas.bind("<Configure>", lambda _event: self._redraw_compare_canvas())
        canvas.bind("<Button-1>", lambda event: self._set_compare_split_from_canvas(canvas, event.x))
        canvas.bind("<B1-Motion>", lambda event: self._set_compare_split_from_canvas(canvas, event.x))
        self.compare_canvas_large = canvas
        window.bind("<Escape>", lambda _event: window.attributes("-fullscreen", False))
        self._redraw_compare_canvas()

    def _set_compare_images(self, before_image: Image.Image, after_image: Image.Image) -> None:
        aligned_before, aligned_after = align_before_after_images(before_image, after_image, RESAMPLE_FILTER)
        self.compare_before_pil = aligned_before
        self.compare_after_pil = aligned_after
        self._source_preview_pil = None
        self.compare_slider_var.set(50.0)
        try:
            pct = float(self.compare_frame_pct_var.get())
            key = self._compare_cache_key_for_pct(pct)
            self._compare_cache[key] = (aligned_before.copy(), aligned_after.copy())
            self._compare_cache_key = key
        except Exception:
            pass
        self._redraw_compare_canvas()

    def _render_compare_to_canvas(self, canvas: tk.Canvas, photo_attr: str) -> None:
        if not PIL_AVAILABLE:
            return

        canvas_w = max(2, canvas.winfo_width())
        canvas_h = max(2, canvas.winfo_height())

        if self.compare_before_pil is None or self.compare_after_pil is None:
            source = getattr(self, "_source_preview_pil", None)
            if source is None:
                return
            fitted = source.resize((canvas_w, canvas_h), RESAMPLE_FILTER)
            photo = ImageTk.PhotoImage(fitted)
            setattr(self, photo_attr, photo)
            canvas.delete("all")
            canvas.create_image(0, 0, anchor=NW, image=photo)
            canvas.create_text(
                12,
                12,
                text="Source frame — generating AI compare…",
                fill="#b8d4ff",
                font=("Segoe UI", 9, "bold"),
                anchor=NW,
            )
            if self.preview_crop_mode_var.get() != "Full frame":
                x0, y0, x1, y1 = self._preview_crop_box(source)
                sx = canvas_w / max(1, source.width)
                sy = canvas_h / max(1, source.height)
                canvas.create_rectangle(
                    x0 * sx,
                    y0 * sy,
                    x1 * sx,
                    y1 * sy,
                    outline="#00e7ff",
                    width=3,
                    dash=(7, 4),
                )
                canvas.create_text(
                    (x0 * sx) + 8,
                    (y0 * sy) + 8,
                    text="AI detail crop — click to move",
                    fill="#d8fbff",
                    font=("Segoe UI", 9, "bold"),
                    anchor=NW,
                )
            return

        before_fit = self.compare_before_pil.resize((canvas_w, canvas_h), RESAMPLE_FILTER)
        after_fit = self.compare_after_pil.resize((canvas_w, canvas_h), RESAMPLE_FILTER)

        split = int((self.compare_slider_var.get() / 100.0) * canvas_w)
        split = max(1, min(canvas_w - 1, split))
        composite = before_fit.copy()
        composite.paste(after_fit.crop((split, 0, canvas_w, canvas_h)), (split, 0))

        draw = ImageDraw.Draw(composite)
        is_hover = bool(getattr(self, "compare_hover_near_line", False))
        line_width = 4 if is_hover else 3
        line_color = "#00ffff" if is_hover else "#00e7ff"
        for offset in range(-line_width//2, line_width//2 + 1):
            draw.line([(split + offset, 0), (split + offset, canvas_h)], fill=line_color, width=1)

        # Draw an oval drag handle with shadow + gradient for a subtle 3D look.
        if canvas_h >= 18 and canvas_w >= 18:
            handle_h = min(64, max(12, canvas_h - 10))
            handle_w = 18
            handle_top = max(4, (canvas_h - handle_h) // 2)
            handle_bottom = min(canvas_h - 4, handle_top + handle_h)
            handle_left = split - handle_w // 2
            handle_right = split + handle_w // 2
            radius = max(3, handle_w // 2)

            # Guard against invalid draw boxes on tiny canvases.
            if handle_bottom > handle_top and handle_right > handle_left:
                # Soft drop shadow.
                shadow_dx = 2
                shadow_dy = 3
                shadow_box = (
                    handle_left + shadow_dx,
                    handle_top + shadow_dy,
                    handle_right + shadow_dx,
                    handle_bottom + shadow_dy,
                )
                draw.rounded_rectangle(shadow_box, radius=radius, fill="#00000088")

                # Vertical gradient fill.
                top_rgb = (95, 224, 255) if is_hover else (70, 177, 220)
                bottom_rgb = (18, 72, 108) if is_hover else (14, 52, 82)
                inner_left = handle_left + 1
                inner_right = handle_right - 1
                inner_top = handle_top + 1
                inner_bottom = handle_bottom - 1
                gradient_height = max(1, inner_bottom - inner_top)
                for y in range(inner_top, inner_bottom + 1):
                    t = (y - inner_top) / float(gradient_height)
                    r = int(top_rgb[0] + (bottom_rgb[0] - top_rgb[0]) * t)
                    g = int(top_rgb[1] + (bottom_rgb[1] - top_rgb[1]) * t)
                    b = int(top_rgb[2] + (bottom_rgb[2] - top_rgb[2]) * t)
                    draw.line([(inner_left, y), (inner_right, y)], fill=(r, g, b))

                handle_outline = "#bff7ff" if is_hover else "#88dbef"
                draw.rounded_rectangle((handle_left, handle_top, handle_right, handle_bottom), radius=radius, outline=handle_outline, width=2)

        # Store separator position for hover detection (only on main canvas)
        if canvas is self.compare_canvas:
            self.compare_separator_x = split
        draw.rectangle((10, 10, 120, 36), fill="#0f1f36")
        draw.rectangle((canvas_w - 130, 10, canvas_w - 10, 36), fill="#0f1f36")
        draw.text((18, 17), "Before", fill="#cde3ff")
        draw.text((canvas_w - 122, 17), "After", fill="#cde3ff")

        photo = ImageTk.PhotoImage(composite)
        setattr(self, photo_attr, photo)
        canvas.delete("all")
        canvas.create_image(0, 0, anchor="nw", image=photo)
        icon_size = 28
        pad = 10
        x2 = canvas_w - pad
        y2 = canvas_h - pad
        x1 = x2 - icon_size
        y1 = y2 - icon_size
        canvas.create_rectangle(x1, y1, x2, y2, fill="#0f1f36", outline="#6de1ff", width=1, tags=("fullscreen_icon",))
        # Draw a standard fullscreen-style corner glyph instead of [] text.
        c = "#cde3ff"
        m = 6
        l = 5
        # Top-left corner
        canvas.create_line(x1 + m, y1 + m + l, x1 + m, y1 + m, x1 + m + l, y1 + m, fill=c, width=2, tags=("fullscreen_icon",))
        # Top-right corner
        canvas.create_line(x2 - m - l, y1 + m, x2 - m, y1 + m, x2 - m, y1 + m + l, fill=c, width=2, tags=("fullscreen_icon",))
        # Bottom-left corner
        canvas.create_line(x1 + m, y2 - m - l, x1 + m, y2 - m, x1 + m + l, y2 - m, fill=c, width=2, tags=("fullscreen_icon",))
        # Bottom-right corner
        canvas.create_line(x2 - m - l, y2 - m, x2 - m, y2 - m, x2 - m, y2 - m - l, fill=c, width=2, tags=("fullscreen_icon",))
        canvas.tag_bind("fullscreen_icon", "<Button-1>", lambda _event: self._open_large_compare_window())

    def _redraw_compare_canvas(self) -> None:
        self._render_compare_to_canvas(self.compare_canvas, "compare_photo")
        if self.compare_canvas_large and self.compare_canvas_large.winfo_exists():
            self._render_compare_to_canvas(self.compare_canvas_large, "compare_photo_large")

    def _on_compare_mouse_press(self, event) -> None:
        """Handle mouse press on compare canvas to start dragging separator."""
        if (self.compare_before_pil is None or self.compare_after_pil is None) and self._source_preview_pil is not None:
            if self.preview_crop_mode_var.get() != "Full frame":
                canvas_w = max(1, self.compare_canvas.winfo_width())
                canvas_h = max(1, self.compare_canvas.winfo_height())
                self.preview_crop_center = (
                    max(0.0, min(1.0, event.x / canvas_w)),
                    max(0.0, min(1.0, event.y / canvas_h)),
                )
                self._invalidate_compare_cache()
                self._redraw_compare_canvas()
                self._schedule_auto_compare(delay_ms=200)
            return
        self.compare_dragging = True
        self.compare_canvas.configure(cursor="hand2")
        self._on_compare_mouse_drag(event)

    def _set_compare_split_from_canvas(self, canvas: tk.Canvas, x: int) -> None:
        width = max(2, canvas.winfo_width())
        self.compare_slider_var.set(max(0.0, min(100.0, (float(x) / width) * 100.0)))
        self._redraw_compare_canvas()

    def _on_compare_mouse_drag(self, event) -> None:
        """Handle mouse drag on compare canvas to move separator."""
        if not self.compare_dragging:
            return
        canvas_w = max(2, self.compare_canvas.winfo_width())
        if canvas_w <= 0:
            return
        # Calculate position as percentage (0-100)
        position = max(0, min(100, (event.x / canvas_w) * 100))
        self.compare_slider_var.set(position)
        self._redraw_compare_canvas()

    def _on_compare_mouse_release(self, event) -> None:
        """Handle mouse release on compare canvas to stop dragging separator."""
        self.compare_dragging = False
        self.compare_canvas.configure(cursor="hand2" if self.compare_hover_near_line else "arrow")

    def _on_compare_mouse_motion(self, event) -> None:
        """Track hover near separator and show drag cursor/highlight."""
        hover_zone = 12
        is_near = abs(event.x - self.compare_separator_x) <= hover_zone
        if is_near != self.compare_hover_near_line:
            self.compare_hover_near_line = is_near
            self.compare_canvas.configure(cursor="hand2" if is_near else "arrow")
            self._redraw_compare_canvas()

    def _on_compare_mouse_leave(self, event=None) -> None:
        """Reset hover state/cursor when mouse leaves compare canvas."""
        if self.compare_hover_near_line:
            self.compare_hover_near_line = False
            self.compare_canvas.configure(cursor="arrow")
            self._redraw_compare_canvas()

    @staticmethod
    def _troubleshooting_hints(error_text: str) -> list[str]:
        text = error_text.lower()
        hints: list[str] = []
        if "ffmpeg" in text and "not found" in text:
            hints.append("FFmpeg is missing from PATH. Install FFmpeg and restart the app.")
        if "ffprobe" in text and "not found" in text:
            hints.append("ffprobe is missing from PATH. Ensure FFmpeg tools are installed correctly.")
        if "realesrgan-ncnn-vulkan.exe" in text and "not found" in text:
            hints.append("Reinstall the latest app build; Real-ESRGAN runtime is bundled and should not require manual sidecar files.")
        if "models folder not found" in text:
            hints.append("Reinstall the latest app build; bundled Real-ESRGAN model files are missing or inaccessible.")
        if "permission denied" in text:
            hints.append("Check file/folder permissions and verify output path is writable.")
        if "out of memory" in text or "cannot allocate" in text:
            hints.append("Reduce scale/FPS, disable interpolation, or use a shorter clip for testing.")
        if "exit code" in text:
            hints.append("Review the command logs above; the failing stage and command are shown.")
        if not hints:
            hints.append("Try Fast Preview profile and a short clip duration to isolate the issue quickly.")
        return hints

    def _validate_settings(self) -> PipelineSettings:
        input_raw = self.input_video_var.get().strip()
        output_raw = self.output_video_var.get().strip()

        if not input_raw:
            raise ValueError("Select an input video first")
        if not output_raw:
            raise ValueError("Select an output video path first")

        input_path = Path(input_raw)
        output_path = Path(output_raw)

        if not input_path.exists() or not input_path.is_file():
            raise ValueError("Select a valid input video or image")
        if PipelineRunner.is_image_input(input_path):
            if PIL_AVAILABLE:
                try:
                    with Image.open(input_path) as probe_img:
                        probe_img.verify()
                except Exception as exc:
                    raise ValueError(f"Input image is not readable: {exc}") from exc
            else:
                width = PipelineRunner._ffprobe_value(input_path, "width")
                if not width or width == "N/A":
                    raise ValueError("Input image is not readable by ffprobe")
        else:
            try:
                probe = [
                    "ffprobe",
                    "-v",
                    "error",
                    "-select_streams",
                    "v:0",
                    "-show_entries",
                    "stream=codec_name,width,height",
                    "-of",
                    "default=noprint_wrappers=1:nokey=1",
                    PipelineRunner._cli_path(input_path),
                ]
                probe_out = subprocess.check_output(probe, text=True, encoding="utf-8", errors="replace", creationflags=_NO_WINDOW).strip()
                if not probe_out:
                    raise ValueError("Input does not contain a readable video stream")
            except subprocess.CalledProcessError as exc:
                raise ValueError(f"Input format is not readable by ffmpeg/ffprobe: {exc}") from exc
            except FileNotFoundError as exc:
                raise ValueError(f"ffprobe not found on PATH: {exc}") from exc
        if output_path.exists() and output_path.is_dir():
            raise ValueError("Output path points to a folder; choose a file name")
        if not output_path.parent.exists():
            raise ValueError("Output folder does not exist")
        model_key = self.model_var.get().strip()
        if not PipelineRunner.is_image_input(input_path):
            try:
                properties = (
                    self._current_media_properties
                    if self._current_media_properties_path == str(input_path)
                    else probe_media(input_path)
                )
                assessment = assess_quality(
                    properties,
                    model_key=model_key,
                    content_name=self.selected_upscaling_profile,
                    target_width=int(self.target_width_var.get()),
                    target_height=int(self.target_height_var.get()),
                )
                if (
                    self.protect_high_bit_precision_var.get()
                    and assessment.precision_model
                    and assessment.precision_scale
                ):
                    model_key = assessment.precision_model
                    self.model_var.set(model_key)
                    self.scale_var.set(assessment.precision_scale)
                    self._sync_display_from_model()
                    self.quality_guard_notice_var.set(
                        f"Quality guard: HDR/10-bit source routed to {model_key} for FP32 DirectML inference."
                    )
            except Exception as exc:
                self.log_queue.put(f"[WARN] Precision guard could not inspect the source: {exc}")
        if model_key not in MODEL_OPTIONS:
            raise ValueError("Select a valid upscale model")
        if model_key == NVIDIA_MODEL_KEY:
            hardware = detect_nvidia_hardware()
            if not hardware.supported:
                raise ValueError(f"NVIDIA RTX Video Super Resolution is unavailable: {hardware.reason}")
            if discover_nvidia_worker(_APP_DIR, _PERSISTENT_DATA_DIR) is None:
                raise ValueError("Install the optional PixelForge NVIDIA RTX engine pack before selecting this profile")
        selected_scale = int(self.scale_var.get())
        allowed_scales = MODEL_NATIVE_SCALES.get(model_key, {selected_scale})
        if selected_scale not in allowed_scales:
            scale_text = ", ".join(f"{value}x" for value in sorted(allowed_scales))
            raise ValueError(
                f"{MODEL_KEY_TO_LABEL.get(model_key, model_key).split('(')[0].strip()} supports {scale_text} with the bundled model. "
                "Choose a compatible scale or select a tested profile."
            )
        if self.target_width_var.get() < 360 or self.target_height_var.get() < 360:
            raise ValueError("Target width and height must be at least 360")
        if self.crf_var.get() < 12 or self.crf_var.get() > 30:
            raise ValueError("CRF must be between 12 and 30")

        return PipelineSettings(
            input_video=input_path,
            output_video=output_path,
            model=self.model_var.get().strip(),
            scale=int(self.scale_var.get()),
            image_format=self.image_format_var.get().strip(),
            threads=self.threads_var.get().strip() or "2:2:2",
            start_time=float(self.start_time_var.get()),
            clip_duration=float(self.clip_duration_var.get()),
            denoise=float(self.denoise_var.get()),
            enable_color=bool(self.enable_color_var.get()),
            vibrance=float(self.vibrance_var.get()),
            contrast=float(self.contrast_var.get()),
            brightness=float(self.brightness_var.get()),
            saturation=float(self.saturation_var.get()),
            gamma=float(self.gamma_var.get()),
            enable_sharpen=bool(self.enable_sharpen_var.get()),
            cas_strength=float(self.cas_strength_var.get()),
            unsharp1=float(self.unsharp1_var.get()),
            unsharp2=float(self.unsharp2_var.get()),
            enable_interpolation=bool(self.enable_interpolation_var.get()),
            target_fps=int(self.target_fps_var.get()),
            interp_engine=self.interp_engine_var.get().strip(),
            rife_model=self.rife_model_var.get().strip(),
            apply_final_scale=bool(self.apply_final_scale_var.get()),
            preserve_aspect_ratio=bool(self.preserve_aspect_ratio_var.get()),
            target_width=int(self.target_width_var.get()),
            target_height=int(self.target_height_var.get()),
            crf=int(self.crf_var.get()),
            encode_preset=self.encode_preset_var.get().strip(),
            video_codec=self.video_codec_var.get().strip(),
            prefer_hardware_encode=bool(self.prefer_hardware_encode_var.get()),
            preserve_media=bool(self.preserve_media_var.get()),
            chunk_size=max(30, int(self.chunk_size_var.get())),
            resume_job=bool(self.resume_job_var.get()),
            include_audio=bool(self.include_audio_var.get()),
            keep_intermediate=bool(self.keep_intermediate_var.get()),
            auto_deinterlace=bool(self.auto_deinterlace_var.get()),
            nvidia_vsr_mode=self.nvidia_vsr_mode_var.get().strip() or "auto-standard",
            restore_detail=self._restore_detail_for_current_profile(self.model_var.get().strip()),
        )

    def _restore_detail_for_current_profile(self, model_key: str) -> float:
        """Tested detail strength for the selected profile; model default otherwise."""
        if model_key not in RESTORE_CATALOG:
            return -1.0
        try:
            preset = get_profile_preset(self.selected_speed_profile, self.selected_upscaling_profile)
        except Exception:
            return -1.0
        if preset.get("model") != model_key:
            return -1.0
        return float(preset.get("restore_detail", -1.0))

    def _estimate_time(self, silent: bool = False) -> None:
        self._start_system_detection()
        if not self.input_video_var.get().strip():
            self.start_button_credit_var.set("(0 credits)")
            self.estimate_summary_var.set("")
            self.estimate_source_var.set("")
            self.estimate_spec_var.set("")
            self.estimate_stage_var.set("")
            self.estimate_tips_var.set("")
            self._set_estimate_visibility(has_input=False)
            return
        try:
            settings = self._validate_settings()
        except Exception as exc:
            self.start_button_credit_var.set("(0 credits)")
            if silent:
                return
            else:
                messagebox.showerror("Invalid settings", str(exc))
            return

        try:
            _duration, fps, effective_duration, frame_count, src_w, src_h = self._collect_processing_metrics(settings)
        except Exception as exc:
            self.start_button_credit_var.set("(0 credits)")
            if silent:
                return
            else:
                messagebox.showerror("ffprobe error", f"Could not read video metadata: {exc}")
            return

        system_factor, system_note = self._get_system_performance_hint()
        stage_seconds = self._estimate_stage_seconds(settings, fps, effective_duration, frame_count, src_w, src_h)
        total_seconds = sum(stage_seconds.values())

        counts = self.stage_timing_profile.get("counts", {})
        avg_count = sum(int(counts.get(str(i), 0)) for i in range(1, 7)) / 6.0
        spread = 0.60 if avg_count < 2 else 0.45 if avg_count < 5 else 0.30 if avg_count < 12 else 0.22
        lower = max(1, int(total_seconds * (1.0 - spread)))
        upper = max(2, int(total_seconds * (1.0 + spread)))
        lower_eta = self._format_eta(lower)
        upper_eta = self._format_eta(upper)

        tips: list[str] = []
        if settings.enable_interpolation:
            if float(settings.target_fps) <= (float(fps) + 0.5):
                tips.append("Interpolation target is not above source FPS; it will be auto-skipped")
            else:
                tips.append("Disable interpolation or lower target FPS")
        else:
            tips.append(f"Interpolation off: output stays at source FPS ({int(round(fps))})")
        if settings.scale >= 4:
            tips.append("Use scale 2 or 3 while testing")
        if settings.model in {"realesrgan-x4plus", "realesrgan-x4plus-anime"}:
            tips.append("Use animevideov3 x2/x3 model for faster drafts")
        if settings.encode_preset in {"medium", "slow"}:
            tips.append("Use encode preset veryfast or faster")
        if settings.apply_final_scale and settings.target_height >= 4320:
            tips.append("Lower target resolution during preview runs")
        if settings.clip_duration == 0:
            tips.append("Set clip duration for quick spot-checks")

        tip_text = " | ".join(tips[:4]) if tips else "Current settings are already speed-oriented."
        stage_lines = [
            f"S1 Extract: {self._format_eta(stage_seconds[1])}",
            f"S2 Upscale: {self._format_eta(stage_seconds[2])}",
            f"S3 Post: {self._format_eta(stage_seconds[3])}",
            f"S4 Reassemble: {self._format_eta(stage_seconds[4])}",
            f"S5 Interpolate: {self._format_eta(stage_seconds[5])}",
            f"S6 Finalize: {self._format_eta(stage_seconds[6])}",
        ]
        self.estimate_var.set(
            "Estimate: approximately {low_eta} to {high_eta} ({low_s}s to {high_s}s). "
            "Frames: {frames:,}. Source: {w}x{h}. {system}.\n"
            "Stage allocation: {stages}.\n"
            "Time-saving options: {tips}".format(
                low_eta=lower_eta,
                high_eta=upper_eta,
                low_s=lower,
                high_s=upper,
                frames=frame_count,
                w=src_w,
                h=src_h,
                system=system_note,
                stages=" | ".join(stage_lines),
                tips=tip_text,
            )
        )
        self.estimate_summary_var.set(f"{lower_eta} to {upper_eta}")
        self.estimate_source_var.set(f"{src_w}x{src_h}  •  {frame_count:,} frames  •  {fps:.1f} fps")
        self.estimate_spec_var.set(system_note)
        self.estimate_stage_var.set(" | ".join(stage_lines))
        self._set_estimate_visibility(has_input=True)
        self.log_queue.put(
            "[INFO] Estimate updated: {low}s to {high}s for ~{frames:,} frames (system factor {sf:.2f}).".format(
                low=lower,
                high=upper,
                frames=frame_count,
                sf=system_factor,
            )
        )
        credits, breakdown = self._calculate_processing_credit_cost(settings, effective_duration, source_fps=fps)
        self.credit_quote_var.set(f"Render cost: {credits} credit(s). Basis: {breakdown}.")
        self.start_button_credit_var.set(f"({credits} credits)")

    def _get_system_performance_hint(self) -> tuple[float, str]:
        self._start_system_detection()
        if self._system_profile_cache:
            return float(self._system_profile_cache.get("factor", 1.0)), str(self._system_profile_cache.get("note", "System detection in progress..."))
        return 1.0, "System detection in progress..."

    @staticmethod
    def _detect_cpu_name() -> str:
        if os.name == "nt":
            try:
                result = subprocess.run(
                    ["wmic", "cpu", "get", "name"],
                    capture_output=True,
                    text=True,
                    encoding="utf-8",
                    errors="replace",
                    timeout=3,
                    check=False,
                    creationflags=_NO_WINDOW,
                )
                lines = [line.strip() for line in result.stdout.splitlines() if line.strip() and line.strip().lower() != "name"]
                if lines:
                    return lines[0]
            except Exception:
                pass

            try:
                result = subprocess.run(
                    [
                        "powershell",
                        "-NoProfile",
                        "-Command",
                        "(Get-CimInstance Win32_Processor | Select-Object -First 1 -ExpandProperty Name)",
                    ],
                    capture_output=True,
                    text=True,
                    encoding="utf-8",
                    errors="replace",
                    timeout=4,
                    check=False,
                    creationflags=_NO_WINDOW,
                )
                value = (result.stdout or "").strip()
                if value:
                    return value
            except Exception:
                pass

        fallback = (platform.processor() or "").strip()
        return fallback or "Unknown CPU"

    @staticmethod
    def _detect_ram_gb() -> int:
        if os.name != "nt":
            return 16
        class _MemoryStatusEx(ctypes.Structure):
            _fields_ = [
                ("dwLength", ctypes.c_ulong),
                ("dwMemoryLoad", ctypes.c_ulong),
                ("ullTotalPhys", ctypes.c_ulonglong),
                ("ullAvailPhys", ctypes.c_ulonglong),
                ("ullTotalPageFile", ctypes.c_ulonglong),
                ("ullAvailPageFile", ctypes.c_ulonglong),
                ("ullTotalVirtual", ctypes.c_ulonglong),
                ("ullAvailVirtual", ctypes.c_ulonglong),
                ("ullAvailExtendedVirtual", ctypes.c_ulonglong),
            ]

        try:
            stat = _MemoryStatusEx()
            stat.dwLength = ctypes.sizeof(_MemoryStatusEx)
            if ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(stat)) == 0:
                return 16
            return max(1, int(round(stat.ullTotalPhys / (1024**3))))
        except Exception:
            return 16

    @staticmethod
    def _detect_primary_gpu_name() -> str:
        if os.name != "nt":
            return "Unknown GPU"

        try:
            result = subprocess.run(
                ["nvidia-smi", "--query-gpu=name", "--format=csv,noheader"],
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=2,
                check=False,
                creationflags=_NO_WINDOW,
            )
            lines = [line.strip() for line in (result.stdout or "").splitlines() if line.strip()]
            if lines:
                return lines[0]
        except Exception:
            pass

        try:
            result = subprocess.run(
                ["wmic", "path", "win32_VideoController", "get", "name"],
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=3,
                check=False,
                creationflags=_NO_WINDOW,
            )
            lines = [line.strip() for line in result.stdout.splitlines() if line.strip() and line.strip().lower() != "name"]
            if lines:
                preferred = [line for line in lines if "microsoft basic" not in line.lower()]
                return preferred[0] if preferred else lines[0]
        except Exception:
            pass

        try:
            result = subprocess.run(
                [
                    "powershell",
                    "-NoProfile",
                    "-Command",
                    "(Get-CimInstance Win32_VideoController | Select-Object -First 1 -ExpandProperty Name)",
                ],
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=4,
                check=False,
                creationflags=_NO_WINDOW,
            )
            lines = [line.strip() for line in (result.stdout or "").splitlines() if line.strip()]
            if lines:
                preferred = [line for line in lines if "microsoft basic" not in line.lower()]
                return preferred[0] if preferred else lines[0]
        except Exception:
            pass

        return "Unknown GPU"

    def _apply_fast_profile(self) -> None:
        self._set_selected_speed_profile("fast")

    def _apply_balanced_profile(self) -> None:
        self._set_selected_speed_profile("balanced")

    def _apply_quality_profile(self) -> None:
        self._set_selected_speed_profile("quality")

    def _apply_nvidia_profile(self) -> None:
        self.nvidia_worker = discover_nvidia_worker(_APP_DIR, self.app_data_dir)
        if not self.nvidia_hardware.supported:
            messagebox.showinfo("NVIDIA RTX unavailable", self.nvidia_hardware.reason)
            return
        if self.nvidia_worker is None:
            self._install_nvidia_pack_async()
            return
        self._set_selected_speed_profile("nvidia")

    def _write_nvidia_auto_setup_marker(self, status: str) -> None:
        try:
            self.nvidia_auto_setup_marker.parent.mkdir(parents=True, exist_ok=True)
            self.nvidia_auto_setup_marker.write_text(
                json.dumps(
                    {
                        "pack_version": NVIDIA_PACK_VERSION,
                        "status": str(status),
                        "gpu": self.nvidia_hardware.name,
                        "updated_at": datetime.now().isoformat(timespec="seconds"),
                    },
                    indent=2,
                ),
                encoding="utf-8",
            )
        except Exception as exc:
            self.log_queue.put(f"[WARN] Could not save NVIDIA auto-setup preference: {exc}")

    def _maybe_offer_nvidia_auto_setup(self) -> None:
        """Offer one automatic first-run setup on genuinely compatible RTX systems."""
        self.nvidia_worker = discover_nvidia_worker(_APP_DIR, self.app_data_dir)
        if not self.nvidia_hardware.supported or self.nvidia_worker is not None:
            return
        if _env_is_truthy(os.environ.get("PIXELFORGE_DISABLE_NVIDIA_AUTO_SETUP", "0")):
            return
        try:
            marker = json.loads(self.nvidia_auto_setup_marker.read_text(encoding="utf-8"))
            if str(marker.get("pack_version") or "") == NVIDIA_PACK_VERSION:
                return
        except (OSError, ValueError, TypeError):
            pass

        confirmed = messagebox.askyesno(
            "Set up NVIDIA RTX acceleration?",
            f"PixelForge detected {self.nvidia_hardware.name} "
            f"({self.nvidia_hardware.vram_mb // 1024} GB VRAM).\n\n"
            "Set up the verified NVIDIA RTX engine automatically now?\n\n"
            "Download: about 585 MB · Installed: about 1 GB\n"
            "NVIDIA RTX is the fastest option for compatible SDR video.\n"
            "Balanced remains the best overall default; Max Detail is the highest-fidelity, slowest path.\n\n"
            "HDR/10-bit sources continue to use PixelForge's precision-safe DirectML path.",
            parent=self,
        )
        if not confirmed:
            self._write_nvidia_auto_setup_marker("declined")
            self.profile_guidance_var.set("RTX setup skipped. Balanced remains the best overall default.")
            return
        self._nvidia_auto_install_active = True
        self._install_nvidia_pack_async(confirm_install=False)

    def _install_nvidia_pack_async(self, *, confirm_install: bool = True) -> None:
        if not self.nvidia_hardware.supported:
            messagebox.showinfo("NVIDIA RTX unavailable", self.nvidia_hardware.reason)
            return
        if confirm_install:
            confirmed = messagebox.askyesno(
                "Set up NVIDIA RTX engine",
                "Set up the verified NVIDIA RTX Video Super Resolution engine?\n\n"
                "Download: about 585 MB\n"
                "Installed size: about 1 GB\n"
                f"Detected: {self.nvidia_hardware.name} ({self.nvidia_hardware.vram_mb // 1024} GB VRAM)\n\n"
                "NVIDIA RTX is the fastest compatible SDR path. Balanced remains the best overall default, "
                "and Max Detail is the highest-fidelity / slowest path. HDR/10-bit sources continue to use "
                "PixelForge's precision-safe DirectML path.",
                parent=self,
            )
            if not confirmed:
                return
        button = self.nvidia_profile_button
        if button is not None:
            button.configure(text="Downloading 0%", state=tk.DISABLED)
        self.profile_guidance_var.set("Downloading and verifying the NVIDIA RTX engine pack…")

        def _progress(downloaded: int, total: int) -> None:
            percent = int((downloaded / total) * 100) if total > 0 else 0
            label = f"Downloading {percent}%" if total > 0 else f"Downloading {downloaded / 1024**2:.0f} MB"
            self.after(0, lambda text=label: button.configure(text=text) if button is not None else None)

        def _worker() -> None:
            archive = self.app_data_dir / "PixelForge-NVIDIA-Pack.download.zip"
            destination = self.app_data_dir / "nvidia-pack"
            candidate = self.app_data_dir / "nvidia-pack-candidate"
            try:
                url = os.environ.get("PIXELFORGE_NVIDIA_PACK_URL", "").strip()
                sha = os.environ.get("PIXELFORGE_NVIDIA_PACK_SHA256", "").strip()
                kwargs = {"progress": _progress}
                if url:
                    kwargs["url"] = url
                if sha:
                    kwargs["expected_sha256"] = sha
                download_nvidia_pack(archive, **kwargs)
                candidate_worker = install_nvidia_pack(archive, candidate)
                environment = os.environ.copy()
                environment.setdefault("PIXELFORGE_NVIDIA_CACHE", str(self.app_data_dir / "nvidia-cache"))
                probe = subprocess.run(
                    [str(candidate_worker), "--probe"],
                    capture_output=True,
                    text=True,
                    encoding="utf-8",
                    errors="replace",
                    timeout=90,
                    check=False,
                    env=environment,
                    creationflags=_NO_WINDOW,
                )
                if probe.returncode != 0 or '"ok": true' not in (probe.stdout or "").lower():
                    raise RuntimeError((probe.stderr or probe.stdout or "NVIDIA runtime probe failed")[-3000:])
                installed_worker = activate_nvidia_pack(candidate, destination)
                self.nvidia_worker = NvidiaWorker((str(installed_worker),), "installed RTX pack")
                self.after(0, self._finish_nvidia_pack_install)
            except Exception as exc:
                self.log_queue.put(f"[ERROR] NVIDIA RTX pack install failed: {exc}")
                self.after(0, lambda error=str(exc): self._finish_nvidia_pack_install(error))
            finally:
                archive.unlink(missing_ok=True)
                if candidate.exists():
                    shutil.rmtree(candidate, ignore_errors=True)

        threading.Thread(target=_worker, daemon=True).start()

    def _finish_nvidia_pack_install(self, error: str = "") -> None:
        button = self.nvidia_profile_button
        automatic = self._nvidia_auto_install_active
        self._nvidia_auto_install_active = False
        if error:
            if button is not None:
                button.configure(text="Setup RTX", state=tk.NORMAL)
            self.profile_guidance_var.set("NVIDIA RTX install failed; standard profiles are unchanged.")
            self._write_nvidia_auto_setup_marker("failed")
            messagebox.showerror("NVIDIA RTX install failed", error)
            return
        if button is not None:
            button.configure(text="NVIDIA RTX", state=tk.NORMAL)
            self.speed_profile_buttons["nvidia"] = button
        self._write_nvidia_auto_setup_marker("installed")
        self.profile_guidance_var.set("NVIDIA RTX verified: fastest SDR path. Max Detail remains the highest-fidelity path.")
        if not automatic:
            messagebox.showinfo("NVIDIA RTX ready", "The NVIDIA RTX engine passed its GPU inference check and is ready.")
        self._set_selected_speed_profile("nvidia")

    def _apply_live_profile(self) -> None:
        self._set_selected_upscaling_profile("live")

    def _apply_anime_profile(self) -> None:
        self._set_selected_upscaling_profile("animation")

    def _apply_restore_profile(self) -> None:
        self._set_selected_upscaling_profile("restore")

    def _start_processing(self) -> None:
        self._normalize_interpolation_choice(show_feedback=True)
        if self.worker_thread and self.worker_thread.is_alive():
            messagebox.showwarning("Busy", "Processing is already running.")
            return

        try:
            settings = self._validate_settings()
        except Exception as exc:
            messagebox.showerror("Invalid settings", str(exc))
            return

        token = self.billing_token_var.get().strip()
        if not token or not is_valid_paid_access_token(token):
            messagebox.showerror("Billing required", "A valid billing token is required before processing.")
            return

        try:
            _duration, _fps, effective_duration, _frames, _src_w, _src_h = self._collect_processing_metrics(settings)
            required_credits, breakdown = self._calculate_processing_credit_cost(settings, effective_duration, source_fps=_fps)
        except Exception as exc:
            messagebox.showerror("Billing estimate failed", f"Could not calculate processing credits: {exc}")
            return

        if not PipelineRunner.is_image_input(settings.input_video):
            try:
                properties = probe_media(settings.input_video)
                assessment = assess_quality(
                    properties,
                    model_key=settings.model,
                    content_name=self.selected_upscaling_profile,
                    target_width=settings.target_width,
                    target_height=settings.target_height,
                )
            except Exception:
                assessment = None
            if assessment and assessment.requires_extreme_scale_confirmation:
                proceed = messagebox.askyesno(
                    "Extreme enlargement",
                    f"This output is {assessment.enlargement_factor:.1f}x larger per dimension. The AI model "
                    "recovers detail up to its native scale; remaining enlargement is high-quality final scaling "
                    "and may not look better.\n\nGenerate the three detail previews first. Continue only if they look credible.\n\nContinue?",
                )
                if not proceed:
                    return

        render_metadata = {
            "profile": self.selected_speed_profile,
            "content_type": self.selected_upscaling_profile,
            "model": settings.model,
            "scale": settings.scale,
            "duration_bucket": self._duration_bucket(effective_duration),
            "source_size": f"{_src_w}x{_src_h}",
            "target_fps": settings.target_fps,
            "interpolation": bool(settings.enable_interpolation),
        }
        try:
            reservation = self.billing_backend.reserve_credits(token, required_credits, render_metadata)
        except Exception as exc:
            messagebox.showerror(
                "Billing Unavailable",
                f"PixelForge could not securely reserve credits for this render.\n\n{exc}\n\n"
                "Check your connection and try again; no credits were charged.",
            )
            return

        remaining = int(reservation.get("credits", 0) or 0)
        reservation_id = str(reservation.get("reservation_id") or "").strip()
        if not reservation.get("ok") or not reservation_id:
            self._refresh_billing_status(silent=True)
            if reservation.get("payment_required"):
                messagebox.showwarning(
                    "Insufficient Credits",
                    f"This render needs {required_credits} credits but only {remaining} are available.\n\n"
                    "Click Buy Credits to add more.",
                )
            else:
                messagebox.showerror(
                    "Billing Unavailable",
                    str(reservation.get("error") or "PixelForge could not reserve credits. Try again shortly."),
                )
            return

        self._charged_token = token
        self._charged_credits = required_credits
        self._active_reservation_id = reservation_id
        self._stop_requested_by_user = False
        self._current_run_output = settings.output_video
        self.available_credits_var.set(str(remaining))
        self._reset_progress_state()
        self.credit_quote_var.set(f"Render cost locked: {required_credits} credit(s). Basis: {breakdown}.")
        self.start_button_credit_var.set(f"({required_credits} credits)")
        self.billing_status_var.set(
            f"Billing: {required_credits} credits reserved. They are returned automatically if the render fails or is cancelled. Available balance: {remaining}."
        )
        self.log_queue.put(
            f"[INFO] Securely reserved {required_credits} credits for this run ({reservation_id})."
        )
        self._record_telemetry_event_async("render_reserved", {**render_metadata, "reservation_id": reservation_id})

        self.stop_event.clear()
        self._set_progress_visible(True)
        self._set_processing_controls_active(True)
        self._active_stage_pred_seconds = self._estimate_stage_seconds(settings, _fps, effective_duration, _frames, _src_w, _src_h)
        self.runner = PipelineRunner(settings=settings, log_queue=self.log_queue, stop_event=self.stop_event)
        self.worker_thread = threading.Thread(target=self._run_worker, daemon=True)
        self.worker_thread.start()
        self.log_queue.put("[INFO] Starting v11b pipeline...")
        self.log_queue.put("[DEBUG] Model={model} Scale={scale} FPS={fps} Interpolation={interp} Output={output}".format(
            model=settings.model,
            scale=settings.scale,
            fps=settings.target_fps,
            interp=settings.enable_interpolation,
            output=settings.output_video,
        ))
        self.log_queue.put(f"[DEBUG] Real-ESRGAN threads (-j): {settings.threads}")

    def _run_worker(self) -> None:
        try:
            assert self.runner is not None
            self.runner.run()
            self._cleanup_output_if_canceled()
            was_canceled = self._stop_requested_by_user
            output_path = self._current_run_output
            output_exists = (
                output_path is not None
                and output_path.exists()
                and output_path.is_file()
            )
            if was_canceled:
                release = self.billing_backend.release_reservation(
                    self._charged_token or "", self._active_reservation_id
                )
                returned_balance = int(release.get("credits", 0) or 0)
                self.log_queue.put(
                    f"[WARN] Processing canceled by user. No output file was kept. Reserved credits were returned; balance: {returned_balance}."
                )
                self._record_telemetry_event(
                    "render_cancelled", {"reservation_id": self._active_reservation_id, "outcome": "cancelled"}
                )
            elif output_exists and self._charged_token and self._charged_credits > 0 and self._active_reservation_id:
                charged_credits = self._charged_credits
                try:
                    committed = self.billing_backend.commit_reservation(
                        self._charged_token, self._active_reservation_id
                    )
                    new_balance = int(committed.get("credits", 0) or 0)
                    self.log_queue.put(
                        f"[INFO] Processing completed. Charged {charged_credits} credits. Remaining balance: {new_balance}."
                    )
                    self.after(
                        0,
                        lambda b=new_balance, c=charged_credits: self.billing_status_var.set(
                            f"Billing: charged {c} credits for completed render. Remaining balance: {b}."
                        ),
                    )
                except Exception as billing_exc:
                    self._queue_pending_billing_commit(self._active_reservation_id, charged_credits)
                    self.log_queue.put(
                        f"[WARN] Output completed, but final billing confirmation is pending and will retry automatically: {billing_exc}"
                    )
                    self.after(
                        0,
                        lambda: self.billing_status_var.set(
                            "Billing: render completed; secure charge confirmation is pending and will retry automatically."
                        ),
                    )
                self._record_telemetry_event(
                    "render_completed", {"reservation_id": self._active_reservation_id, "outcome": "completed"}
                )
                out_path = self._current_run_output
                self.after(0, lambda p=out_path: self._post_render_feedback(p))
            else:
                release = self.billing_backend.release_reservation(
                    self._charged_token or "", self._active_reservation_id
                )
                self.log_queue.put(
                    f"[WARN] Pipeline exited without a valid output. Reserved credits were returned; balance: {int(release.get('credits', 0) or 0)}."
                )
                self._record_telemetry_event(
                    "render_failed", {"reservation_id": self._active_reservation_id, "outcome": "missing_output"}
                )
            self._charged_token = None
            self._charged_credits = 0
            self._active_reservation_id = ""
            self._current_run_output = None
            self._stop_requested_by_user = False
            self._active_stage_pred_seconds = {}
            self.after(0, lambda: self._set_total_progress(0.0 if was_canceled else 100.0, allow_decrease=was_canceled))
            self.after(0, lambda: self._set_progress_visible(False))
            self.after(0, lambda: self._set_processing_controls_active(False))
            self.after(0, lambda: self._refresh_billing_status(silent=True))
        except Exception as exc:
            reservation_id = self._active_reservation_id
            charged_token = self._charged_token or ""
            if reservation_id:
                try:
                    released = self.billing_backend.release_reservation(charged_token, reservation_id)
                    self.log_queue.put(
                        f"[INFO] Returned reserved credits after failure. Balance: {int(released.get('credits', 0) or 0)}."
                    )
                except Exception as release_exc:
                    self.log_queue.put(f"[WARN] Credit release will be retried by reservation expiry: {release_exc}")
                event_name = "render_cancelled" if self._stop_requested_by_user else "render_failed"
                self._record_telemetry_event(
                    event_name,
                    {
                        "reservation_id": reservation_id,
                        "outcome": "cancelled" if self._stop_requested_by_user else "failed",
                        "error_code": type(exc).__name__,
                    },
                )
            self._charged_token = None
            self._charged_credits = 0
            self._active_reservation_id = ""
            self._cleanup_output_if_canceled()
            self._current_run_output = None
            self._stop_requested_by_user = False
            self._active_stage_pred_seconds = {}
            self.log_queue.put(f"[ERROR] {exc}")
            for hint in self._troubleshooting_hints(str(exc)):
                self.log_queue.put(f"[HINT] {hint}")
            self.log_queue.put("[DEBUG] Traceback follows:")
            self.log_queue.put(traceback.format_exc())
            self.after(0, lambda: self._set_total_progress(0.0, allow_decrease=True))
            self.after(0, lambda: self._set_progress_visible(False))
            self.after(0, lambda: self._set_processing_controls_active(False))
            self.after(0, lambda: self._refresh_billing_status(silent=True))

    def _stop_processing(self) -> None:
        if not (self.worker_thread and self.worker_thread.is_alive()):
            self.log_queue.put("[WARN] Stop requested, but no active processing run was detected.")
            return

        self._stop_requested_by_user = True
        self.stop_event.set()
        if self.runner and self.runner.current_process:
            try:
                self.runner.current_process.terminate()
            except Exception:
                pass

        if self._charged_token and self._charged_credits > 0:
            self.log_queue.put(
                f"[WARN] Stop pressed: {self._charged_credits} reserved credits will be returned when the worker exits."
            )
            self.billing_status_var.set("Billing: stop requested. Reserved credits will be returned automatically.")

        self.log_queue.put("[WARN] Stop requested by user.")
        self._set_total_progress(0.0, allow_decrease=True)
        self._set_progress_visible(False)

    def _poll_log_queue(self) -> None:
        while True:
            try:
                message = self.log_queue.get_nowait()
            except Empty:
                break
            if self._handle_progress_message(message):
                continue
            self._update_progress_from_log_fallback(message)
            tag = "info"
            lowered = message.lower()
            if "[error]" in lowered:
                tag = "error"
            elif "[warn]" in lowered:
                tag = "warn"
            elif "[hint]" in lowered:
                tag = "hint"
            elif "[debug]" in lowered:
                tag = "debug"
            self.log_text.insert(END, message + "\n", tag)
            self.log_text.see(END)
        self.after(120, self._poll_log_queue)


def main() -> None:
    checkout_url = _get_checkout_window_arg(sys.argv)
    if checkout_url is not None:
        raise SystemExit(_run_checkout_window_only(checkout_url))

    app = V11BApp()
    app._register_auto_estimate_watchers()
    app._register_auto_compare_watchers()
    app.after(250, app._maybe_show_first_run_content_picker)
    app.after(120, app._ensure_window_visible)
    app.mainloop()


if __name__ == "__main__":
    main()
