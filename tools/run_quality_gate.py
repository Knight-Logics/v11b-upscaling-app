"""One-shot PixelForge quality gate (runs hidden from RUN_QUALITY_GATE.vbs).

1. Optional: GPU screen of restore networks/heads (``--screen <folder>``).
2. The matched-source representative benchmark through the real app pipeline
   (frame-index aligned VMAF, VMAF-NEG, SSIM, PSNR; v1.0.22 rows for before/after).
3. The unit-test suite.
4. Optional: remove research-only screening models so they never get bundled.

Everything is logged to ``_benchmarks/quality-gate.log``; a JSON summary lands in
``_benchmarks/quality-gate.json`` and ``_benchmarks/quality-gate.done`` marks the end.
"""

from __future__ import annotations

import argparse
import json
import shutil
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
NO_WINDOW = getattr(subprocess, "CREATE_NO_WINDOW", 0)
BENCH = ROOT / "_benchmarks"


def step(name: str, command: list[str], log, summary: dict) -> int:
    log.write(f"\n===== {name} :: {' '.join(command)}\n")
    log.flush()
    started = time.perf_counter()
    code = subprocess.run(command, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT, creationflags=NO_WINDOW).returncode
    summary["steps"].append({"name": name, "exit_code": code, "seconds": round(time.perf_counter() - started, 1)})
    log.write(f"===== {name} finished with exit code {code}\n")
    log.flush()
    return code


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--screen", default="", help="onnx-models subfolder to screen first (e.g. screen2)")
    parser.add_argument("--screen-details", default="1.0,1.25,1.5")
    parser.add_argument("--cleanup-screen", action="store_true",
                        help="delete onnx-models/screen* research folders afterwards (never shipped)")
    parser.add_argument("--skip-benchmark", action="store_true")
    args = parser.parse_args()

    BENCH.mkdir(exist_ok=True)
    done = BENCH / "quality-gate.done"
    done.unlink(missing_ok=True)
    # If an earlier GPU screen is still running, let it finish first (max 45 min)
    # so the two jobs never compete for the GPU or delete each other's models.
    first_screen_log = BENCH / "screen.log"
    first_screen_done = BENCH / "representative-v1020" / "report" / "screen.done"
    deadline = time.time() + 45 * 60
    while first_screen_log.is_file() and not first_screen_done.is_file() and time.time() < deadline:
        if time.time() - first_screen_log.stat().st_mtime > 20 * 60:
            break  # stale log from an interrupted run
        time.sleep(15)
    summary: dict = {"started": time.strftime("%Y-%m-%d %H:%M:%S"), "steps": []}
    python = sys.executable
    with (BENCH / "quality-gate.log").open("w", encoding="utf-8") as log:
        # v1.0.23 adds opencv-python-headless (motion-compensated deinterlacing).
        step("requirements", [python, "-m", "pip", "install", "-q", "--disable-pip-version-check",
                              "-r", "requirements.txt"], log, summary)
        if args.screen:
            step("restore screen", [python, "tools/screen_restore_models.py", "--models", f"onnx-models/{args.screen}",
                                    "--details", args.screen_details, "--tag", f"-{args.screen}"], log, summary)
        if not args.skip_benchmark:
            step("representative benchmark", [python, "tools/benchmark_representative_video.py", "--force"], log, summary)
        step("unit tests", [python, "-m", "unittest", "discover", "-s", "tests", "-v"], log, summary)
        if args.cleanup_screen:
            for folder in sorted((ROOT / "onnx-models").glob("screen*")):
                if folder.is_dir():
                    shutil.rmtree(folder, ignore_errors=True)
                    log.write(f"Removed research models: {folder}\n")
            for launcher in (ROOT / "RUN_QUALITY_SCREEN.vbs",):
                launcher.unlink(missing_ok=True)
    summary["finished"] = time.strftime("%Y-%m-%d %H:%M:%S")
    (BENCH / "quality-gate.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    done.write_text(summary["finished"], encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
