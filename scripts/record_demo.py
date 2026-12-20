"""Record a narrated, chapter-annotated HD walkthrough video of the live Executable Iceberg Studio.

Drives the REAL live Docker stack at http://127.0.0.1:18092 (MinIO S3, Iceberg REST, LakeSail,
Wasmtime Rust-WASM, Python, Node.js, and Bash/awk), displays crisp chapter cards between scenes,
synthesizes synced spoken voiceover clips (Windows System.Speech when available), and muxes
everything into docs/demo/walkthrough.mp4 + docs/demo/walkthrough-preview.gif + screenshots.

    python scripts/record_demo.py
"""
from __future__ import annotations

import asyncio
import os
import shlex
import shutil
import subprocess
import tempfile
import time
import wave
from pathlib import Path

from playwright.sync_api import sync_playwright

ROOT = Path(__file__).resolve().parents[1]
OUT_DIR = ROOT / "docs" / "demo"
URL = os.environ.get("STUDIO_URL", "http://127.0.0.1:18092")

SCENES = [
    {
        "id": "01_deploy_v1",
        "kicker": "SCENE 1 OF 8 · PLANNED DEPLOY",
        "title": "Deploy a New Table Carrying Its Own Python Code & Cron Schedule",
        "body": "We create story.anomalies with a signed Python v1.0.0 executable (3 columns, z > 2.5) and embed cron(*/5 * * * ? *) inside its Iceberg Puffin .stats file.",
        "watch": "WATCH: S3 pulls input Parquet -> writes Parquet + Puffin .stats -> Live LakeSail query shows 3 columns.",
        "voice": "Scene one. Planned deploy of a new Iceberg table. We run a signed Python transform on a write-audit-publish branch, attach the code and a five-minute cron schedule inside the table's Puffin stats file in S3, and fast-forward main. Notice the live LakeSail query showing three columns, and the exact files written to MinIO S3.",
        "selector": "button:has-text('1. Deploy v1.0.0 (Python)')",
        "card_s": 2.6,
        "hold_s": 5.5,
        "shot": "scene1-deploy.png",
    },
    {
        "id": "02_cron_auto",
        "kicker": "SCENE 2 OF 8 · CRON MATERIALIZED VIEW",
        "title": "New Data Arrives -> LakeSail Reads the Schedule & Pulls Code From S3",
        "body": "400 new sensor readings land in MinIO. The scheduler reads cron(*/5 * * * ? *) from the table manifest, pulls v1.0.0-py directly from S3 Puffin .stats, verifies its Ed25519 signature, and refreshes main.",
        "watch": "WATCH: S3 panel shows PULL CODE from metadata/*.stats -> Live query updates automatically.",
        "voice": "Scene two. Four hundred new sensor readings arrive in S3. Instead of an external pipeline definition, the scheduler reads the cron expression directly from the table manifest, pulls the signed Python executable out of S3 Puffin stats, verifies its signature, and refreshes main automatically.",
        "selector": "button:has-text('2. Cron Tick + 400 Readings')",
        "card_s": 2.6,
        "hold_s": 5.5,
    },
    {
        "id": "03_gate_fail",
        "kicker": "SCENE 3 OF 8 · QUALITY GATE ISOLATION",
        "title": "A Broken Release Fails Its Gate & Stays Quarantined on a Branch",
        "body": "A buggy SQL release emits NULL values. LakeSail writes it to an isolated Iceberg branch, fails the not_null(value) gate, and blocks the fast-forward merge.",
        "watch": "WATCH: Red GATE FAILED branch appears in the graph -> main and live queries never see bad data.",
        "voice": "Scene three. A buggy SQL release produces null values. LakeSail writes it onto a separate Iceberg branch, runs the not-null quality gate, and blocks the merge. The broken snapshot stays quarantined in red on its branch while main and live queries stay completely untouched.",
        "selector": "button:has-text('3. Broken SQL Gate Fail')",
        "card_s": 2.4,
        "hold_s": 5.0,
    },
    {
        "id": "04_propose_v2",
        "kicker": "SCENE 4 OF 8 · A/B UPGRADE & TABLE-SHAPE VALIDATION",
        "title": "Upgrade Python -> Rust-WASM v2.0.0 on a Branch (+New Column z_score)",
        "body": "We test a compiled Rust WebAssembly v2.0.0 release on branch try_v2_rust. It swaps the runtime from Python to Rust-WASM and evolves the Iceberg table shape by adding a fourth column: z_score.",
        "watch": "WATCH: Interactive Approval Modal compares BEFORE (main, Python, 3 cols) vs AFTER (branch, Rust-WASM, 4 cols +z_score).",
        "voice": "Scene four. A planned language-agnostic upgrade. We run a compiled Rust WebAssembly binary on branch try v2 rust. It upgrades the runtime from Python to Rust WASM and evolves the table shape by adding a new z-score column. Validation pauses before merging and prompts the operator with a side-by-side before and after preview.",
        "selector": "button:has-text('4. A/B Upgrade -> Rust-WASM v2.0')",
        "card_s": 2.6,
        "hold_s": 6.5,
        "shot": "scene4-approval.png",
    },
    {
        "id": "05_approve_v2",
        "kicker": "SCENE 5 OF 8 · APPROVE & FAST-FORWARD MERGE",
        "title": "Accept the Shape Change -> Fast-Forward Merge -> Live Query Updates",
        "body": "The operator approves the new schema and Rust-WASM runtime. LakeSail fast-forwards main to branch try_v2_rust and drops the trial branch.",
        "watch": "WATCH: main moves to v2.0.0-rust (Rust-WASM) -> Live LakeSail query immediately shows the 4-column dataset with z_score.",
        "voice": "Scene five. We approve the change. LakeSail fast-forwards main to the Rust WebAssembly branch and drops the trial branch. Instantly, live SQL queries return the new four-column dataset with real z-score values, and the Puffin blob on main now carries the compiled Rust WASM binary.",
        "selector": "#btn-approve",
        "card_s": 2.0,
        "hold_s": 5.5,
    },
    {
        "id": "06_polyglot",
        "kicker": "SCENE 6 OF 8 · LANGUAGE-AGNOSTIC EXECUTOR",
        "title": "Run the Exact Same Logic in 5 Languages on Parallel Iceberg Branches",
        "body": "SQL (LakeSail), Rust (WASM), Python (Arrow IPC), Node.js (JSONL), and Bash/awk (TSV) all execute against the same pinned snapshot on separate Iceberg branches.",
        "watch": "WATCH: 5-Language Parity Matrix confirms 0 row differences across all five languages.",
        "voice": "Scene six. Proving the executable layer is completely language-agnostic. We run the exact same four-column detector in LakeSail SQL, Rust WebAssembly, Python, Node JS, and Bash with awk on five parallel Iceberg branches. LakeSail compares every branch with EXCEPT ALL: zero row differences across all five languages.",
        "selector": "button:has-text('5. Verify All 5 Languages')",
        "card_s": 2.5,
        "hold_s": 6.5,
        "shot": "studio-preview.png",
    },
    {
        "id": "07_rollback",
        "kicker": "SCENE 7 OF 8 · PRODUCTION INCIDENT ROLLBACK",
        "title": "Downstream Users Hit an Issue -> 1-Commit Rollback Restores Data & Python Code",
        "body": "Suppose a downstream dashboard breaks on v2.0.0-rust. One Iceberg rollback_to_snapshot commit (~40 ms) restores both the original rows AND the attached Python v1.0.0 executable.",
        "watch": "WATCH: Active Executable on main snaps right back from Rust-WASM (893 KB) to Python transform.py!",
        "voice": "Scene seven. Imagine downstream users report an issue after the merge. One metadata rollback commit moves main back to version one point zero in milliseconds. Crucially, the active executable attached to main automatically snaps back from Rust WebAssembly to the original Python transform.",
        "selector": "#btn-revert",
        "card_s": 2.6,
        "hold_s": 5.5,
        "shot": "studio-branches.png",
    },
    {
        "id": "08_post_rollback_cron",
        "kicker": "SCENE 8 OF 8 · PROOF AFTER ROLLBACK",
        "title": "New Data Arrives -> Cron Automatically Pulls & Runs Original Python v1.0.0!",
        "body": "400 more readings land in S3 and the cron schedule fires again. Because the table rolled back both data and code, the scheduler pulls v1.0.0-py from S3 — NOT v2.0.0-rust — and refreshes main.",
        "watch": "WATCH: S3 PULL CODE fetches v1.0.0-py -> Python runs automatically -> Live query updates cleanly.",
        "voice": "Scene eight, the payoff. Four hundred more sensor readings arrive and the cron schedule triggers again. Because rolling back the table rolled back its code, the scheduler pulls the original Python version one executable from S3, runs it automatically, and refreshes main without touching the rolled-back Rust release.",
        "selector": "button:has-text('7. Post-Rollback Cron')",
        "card_s": 2.6,
        "hold_s": 6.5,
    },
]


NEURAL_VOICE = os.environ.get("DEMO_VOICE", "en-US-AvaNeural")


def synth_tts(text: str, out_base: Path) -> tuple[Path | None, float]:
    """Generate natural human female neural narration via edge-tts (falling back to Windows SAPI)."""
    try:
        import edge_tts

        out_mp3 = out_base.with_suffix(".mp3")

        async def _run() -> float:
            comm = edge_tts.Communicate(text, NEURAL_VOICE, rate="+8%")
            last_end_s = 0.0
            with out_mp3.open("wb") as f:
                async for chunk in comm.stream():
                    if chunk["type"] == "audio":
                        f.write(chunk["data"])
                    elif chunk["type"] in ("WordBoundary", "SentenceBoundary"):
                        end_s = (chunk["offset"] + chunk["duration"]) / 10_000_000.0
                        if end_s > last_end_s:
                            last_end_s = end_s
            return last_end_s + 1.4

        dur = asyncio.run(_run())
        if out_mp3.exists() and out_mp3.stat().st_size > 0:
            return out_mp3, max(dur, 3.0)
    except Exception as exc:
        print(f"edge-tts unavailable ({exc}), falling back to Windows SAPI")

    if os.name != "nt":
        return None, 0.0
    out_wav = out_base.with_suffix(".wav")
    ps_script = (
        "Add-Type -AssemblyName System.Speech; "
        "$s = New-Object System.Speech.Synthesis.SpeechSynthesizer; "
        "$s.Rate = 2; "
        "try { $s.SelectVoice('Microsoft Zira Desktop') } catch {}; "
        f"$s.SetOutputToWaveFile('{str(out_wav).replace(chr(39), chr(39)*2)}'); "
        f"$s.Speak('{text.replace(chr(39), chr(39)*2)}'); "
        "$s.Dispose()"
    )
    res = subprocess.run(["powershell", "-NoProfile", "-Command", ps_script], capture_output=True)
    if res.returncode != 0 or not out_wav.exists():
        return None, 0.0
    with wave.open(str(out_wav), "rb") as wf:
        return out_wav, wf.getnframes() / float(wf.getframerate())


def wait_idle(page, timeout_s: float = 50.0) -> None:
    page.wait_for_function(
        "() => window.busy === false && !document.getElementById('said').textContent.startsWith('Connecting') && !document.getElementById('said').textContent.startsWith('Running live')",
        timeout=int(timeout_s * 1000),
    )


def build_gif(mp4_path: Path, gif_path: Path) -> None:
    import cv2
    import numpy as np
    from PIL import Image

    cap = cv2.VideoCapture(str(mp4_path))
    fps = cap.get(cv2.CAP_PROP_FPS) or 25.0
    step = max(1, int(round(fps / 1.5)))
    raw_frames, durations = [], []
    prev = None
    idx = 0
    while True:
        ok, frame = cap.read()
        if not ok:
            break
        if idx % step == 0:
            small = cv2.resize(frame, (880, 495), interpolation=cv2.INTER_AREA)
            if prev is not None and np.mean(np.abs(small.astype(np.int16) - prev.astype(np.int16))) < 0.9:
                durations[-1] += 650
            else:
                raw_frames.append(cv2.cvtColor(small, cv2.COLOR_BGR2RGB))
                durations.append(650)
                prev = small
        idx += 1
    cap.release()
    sample_strip = np.vstack(raw_frames[:: max(1, len(raw_frames) // 14)])
    palette_img = Image.fromarray(sample_strip).quantize(
        colors=128, method=Image.Quantize.FASTOCTREE, dither=Image.Dither.NONE
    )
    quantized = [Image.fromarray(f).quantize(palette=palette_img, dither=Image.Dither.NONE) for f in raw_frames]
    quantized[0].save(
        str(gif_path), save_all=True, append_images=quantized[1:], duration=durations, loop=0, optimize=True
    )
    print(f"Saved GIF: {gif_path} ({gif_path.stat().st_size / 1024:.0f} KB, {len(quantized)} frames)")


def record() -> None:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory() as tmp:
        tmp_dir = Path(tmp)
        audio_tracks: list[tuple[float, Path]] = []
        voice_files: dict[str, Path | None] = {}
        voice_durs: dict[str, float] = {}
        for sc in SCENES:
            audio_path, dur = synth_tts(sc["voice"], tmp_dir / sc["id"])
            voice_files[sc["id"]] = audio_path
            voice_durs[sc["id"]] = dur
            if dur > 0:
                print(f"TTS ({NEURAL_VOICE}) {sc['id']}: {dur:.1f}s")

        with sync_playwright() as p:
            browser = None
            for opts in ({"channel": "chrome"}, {"channel": "msedge"}, {}):
                try:
                    browser = p.chromium.launch(headless=True, **opts)
                    break
                except Exception:
                    continue
            if browser is None:
                raise RuntimeError("No browser available for Playwright")

            context = browser.new_context(
                viewport={"width": 1600, "height": 900},
                record_video_dir=str(tmp_dir),
                record_video_size={"width": 1600, "height": 900},
                device_scale_factor=1,
            )
            page = context.new_page()
            t_start = time.monotonic()
            page.goto(URL, wait_until="networkidle")
            wait_idle(page)

            # Start from a completely clean state
            page.locator("button:has-text('Reset')").first.click()
            wait_idle(page)
            time.sleep(0.8)

            for sc in SCENES:
                scene_t0 = time.monotonic() - t_start
                audio_path = voice_files[sc["id"]]
                if audio_path is not None and voice_durs[sc["id"]] > 0:
                    audio_tracks.append((scene_t0 + 0.15, audio_path))

                # Show crisp chapter intro card
                page.evaluate(
                    "([k, t, b, w]) => window.showCard(k, t, b, w)",
                    [sc["kicker"], sc["title"], sc["body"], sc["watch"]],
                )
                time.sleep(sc["card_s"])
                page.evaluate("() => window.hideCard()")
                time.sleep(0.35)

                # Execute real live action
                loc = page.locator(sc["selector"]).first
                loc.wait_for(state="visible", timeout=20000)
                loc.hover()
                time.sleep(0.35)
                loc.click()
                wait_idle(page)

                said = page.locator("#said").inner_text()
                if "Failed:" in said or said.startswith("Error:"):
                    raise RuntimeError(f"Scene {sc['id']} failed: {said}")

                if sc.get("shot"):
                    time.sleep(0.5)
                    page.screenshot(path=str(OUT_DIR / sc["shot"]))

                # Hold so the voiceover finishes cleanly AND viewers can read S3 + Query + Branches
                elapsed = (time.monotonic() - t_start) - scene_t0
                target_dur = max(sc["card_s"] + sc["hold_s"], voice_durs[sc["id"]] + 2.0)
                if target_dur > elapsed:
                    time.sleep(target_dur - elapsed)

            # Give the final scene's audio tail generous breathing room before closing
            time.sleep(2.5)
            video = page.video
            context.close()
            browser.close()
            raw_webm = Path(video.path())
            shutil.copy2(raw_webm, tmp_dir / "raw.webm")

        # Mux video + time-aligned voiceover tracks into crisp H.264 AAC MP4 via Docker ffmpeg
        ffmpeg_cmd = ["ffmpeg", "-y", "-i", "/work/raw.webm"]
        filter_parts = []
        mix_inputs = []
        for idx, (offset_s, wav_path) in enumerate(audio_tracks, start=1):
            ffmpeg_cmd += ["-i", f"/work/{wav_path.name}"]
            delay_ms = max(0, int(round(offset_s * 1000)))
            filter_parts.append(f"[{idx}:a]adelay={delay_ms}|{delay_ms}[a{idx}]")
            mix_inputs.append(f"[a{idx}]")

        if audio_tracks:
            filter_str = ";".join(filter_parts) + f";{''.join(mix_inputs)}amix=inputs={len(audio_tracks)}:normalize=0[aout]"
            ffmpeg_cmd += [
                "-filter_complex", filter_str,
                "-map", "0:v", "-map", "[aout]",
                "-vf", "scale=1280:720:flags=lanczos",
                "-c:v", "libx264", "-pix_fmt", "yuv420p", "-crf", "26", "-preset", "slow",
                "-c:a", "aac", "-b:a", "64k", "-movflags", "+faststart",
                "/work/walkthrough.mp4",
            ]
        else:
            ffmpeg_cmd += [
                "-vf", "scale=1280:720:flags=lanczos",
                "-c:v", "libx264", "-pix_fmt", "yuv420p", "-crf", "26", "-preset", "slow",
                "-movflags", "+faststart", "/work/walkthrough.mp4",
            ]

        sh_script = tmp_dir / "encode.sh"
        sh_script.write_text(
            "#!/bin/sh\nset -e\n"
            "apt-get update -qq && apt-get install -y -qq --no-install-recommends ffmpeg >/dev/null\n"
            + " ".join(shlex.quote(arg) for arg in ffmpeg_cmd)
            + "\n",
            encoding="utf-8",
            newline="\n",
        )
        subprocess.run(
            ["docker", "run", "--rm", "-v", f"{tmp_dir}:/work", "python:3.12-slim", "sh", "/work/encode.sh"],
            check=True,
        )
        dest_mp4 = OUT_DIR / "walkthrough.mp4"
        shutil.copy2(tmp_dir / "walkthrough.mp4", dest_mp4)
        print(f"Saved narrated MP4: {dest_mp4} ({dest_mp4.stat().st_size / 1024:.0f} KB)")
        build_gif(dest_mp4, OUT_DIR / "walkthrough-preview.gif")


if __name__ == "__main__":
    record()
