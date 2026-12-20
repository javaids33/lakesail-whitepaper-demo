"""Record an automated HD walkthrough video of the live Executable Iceberg Tables Studio.

Drives the REAL live stack at http://127.0.0.1:18092 (MinIO S3, Iceberg REST, LakeSail,
Wasmtime Rust-WASM, Python, Node.js, and Bash/awk), captures a crisp 1600x900 video,
exports docs/demo/walkthrough.webm and docs/demo/walkthrough.mp4, plus a preview PNG.

    python scripts/record_demo.py
"""
from __future__ import annotations

import glob
import os
import shutil
import subprocess
import tempfile
import time
from pathlib import Path

from playwright.sync_api import sync_playwright

ROOT = Path(__file__).resolve().parents[1]
OUT_DIR = ROOT / "docs" / "demo"
URL = os.environ.get("STUDIO_URL", "http://127.0.0.1:18092")


def find_ffmpeg() -> str | None:
    if path := shutil.which("ffmpeg"):
        return path
    # Playwright ships an ffmpeg binary in its browser cache
    candidates = glob.glob(
        os.path.join(os.environ.get("LOCALAPPDATA", ""), "ms-playwright", "ffmpeg-*", "**", "ffmpeg*"),
        recursive=True,
    ) + glob.glob(
        os.path.expanduser("~/.cache/ms-playwright/ffmpeg-*/**/ffmpeg*"),
        recursive=True,
    )
    for c in sorted(candidates, reverse=True):
        name = os.path.basename(c).lower()
        if os.path.isfile(c) and name.startswith("ffmpeg") and (name.endswith(".exe") or "." not in name):
            return c
    return None


def wait_idle(page, timeout_s: float = 45.0) -> None:
    page.wait_for_function("() => !window.busy && !document.querySelector('#ctl button[data-go]:disabled')",
                           timeout=int(timeout_s * 1000))


def click_step(page, selector: str, pause_s: float = 3.8) -> None:
    loc = page.locator(selector).first
    loc.wait_for(state="visible", timeout=15000)
    loc.hover()
    time.sleep(0.45)
    loc.click()
    wait_idle(page)
    said = page.locator("#said").inner_text()
    if "Failed:" in said or said.startswith("Error:"):
        raise RuntimeError(f"UI step {selector!r} failed: {said}")
    time.sleep(pause_s)


def record() -> None:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory() as tmp:
        with sync_playwright() as p:
            browser = None
            for opts in ({"channel": "chrome"}, {"channel": "msedge"}, {}):
                try:
                    browser = p.chromium.launch(headless=True, **opts)
                    break
                except Exception:
                    continue
            if browser is None:
                raise RuntimeError("No Chromium/Chrome/Edge browser available for Playwright")
            context = browser.new_context(
                viewport={"width": 1600, "height": 900},
                record_video_dir=tmp,
                record_video_size={"width": 1600, "height": 900},
                device_scale_factor=1,
            )
            page = context.new_page()
            page.goto(URL, wait_until="networkidle")
            wait_idle(page)

            # Start clean
            click_step(page, "button:has-text('Reset Stack')", pause_s=2.2)

            # Chapter 1: WAP SQL Release v1.0.0
            click_step(page, "button:has-text('1. Release SQL v1.0.0')", pause_s=3.6)

            # Chapter 2: Bad release v1.1.0 -> Instant 1-commit rollback (rows + code)
            click_step(page, "button:has-text('2. Bad Release v1.1.0')", pause_s=3.4)
            click_step(page, "button:has-text('Roll back main here')", pause_s=3.8)

            # Chapter 3: Broken gate v1.2.0 stays isolated on branch
            click_step(page, "button:has-text('3. Broken Gate v1.2.0')", pause_s=3.6)

            # Chapter 4: Git-style A/B trial branches + fast-forward promote of 0-diff rewrite v1.3.0
            click_step(page, "button:has-text('4. A/B Trial Branches')", pause_s=4.0)
            # Click Promote on the 0-rows-diff candidate row
            click_step(page, "#matrix-body tr:has-text('1.3.0') button:has-text('Promote')", pause_s=3.8)

            # Chapter 5: Cron materialized-view tick + 5,000 new orders
            click_step(page, "button:has-text('5. Cron Tick + 5k Orders')", pause_s=4.0)
            page.screenshot(path=str(OUT_DIR / "studio-branches.png"))

            # Chapter 6: Language-agnostic polyglot test (SQL, Rust-WASM, Python, Node, Bash)
            click_step(page, "button:has-text('6. Run All 5 Languages')", pause_s=5.5)

            # Capture crisp preview screenshot showing all 5 languages + branches + S3 files
            page.screenshot(path=str(OUT_DIR / "studio-preview.png"))

            video = page.video
            context.close()
            browser.close()
            raw_webm = Path(video.path())
            dest_webm = OUT_DIR / "walkthrough.webm"
            shutil.copy2(raw_webm, dest_webm)
            print(f"Saved WebM: {dest_webm} ({dest_webm.stat().st_size / 1024:.0f} KB)")

    ffmpeg = find_ffmpeg()
    dest_mp4 = OUT_DIR / "walkthrough.mp4"
    encoded = False
    if ffmpeg:
        res = subprocess.run(
            [
                ffmpeg, "-y", "-i", str(OUT_DIR / "walkthrough.webm"),
                "-c:v", "libx264", "-pix_fmt", "yuv420p", "-crf", "24",
                "-preset", "fast", "-movflags", "+faststart", str(dest_mp4),
            ],
            capture_output=True,
        )
        if res.returncode == 0:
            encoded = True
            print(f"Saved MP4 (H.264): {dest_mp4} ({dest_mp4.stat().st_size / 1024:.0f} KB)")
    if not encoded:
        import cv2

        cap = cv2.VideoCapture(str(OUT_DIR / "walkthrough.webm"))
        fps = cap.get(cv2.CAP_PROP_FPS) or 25.0
        w = int(cap.get(cv2.CAP_PROP_FRAME_WIDTH))
        h = int(cap.get(cv2.CAP_PROP_FRAME_HEIGHT))
        out = cv2.VideoWriter(str(dest_mp4), cv2.VideoWriter_fourcc(*"mp4v"), fps, (w, h))
        while True:
            ok, frame = cap.read()
            if not ok:
                break
            out.write(frame)
        cap.release()
        out.release()
        print(f"Saved MP4 (OpenCV): {dest_mp4} ({dest_mp4.stat().st_size / 1024:.0f} KB)")


if __name__ == "__main__":
    record()
