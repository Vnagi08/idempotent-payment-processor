"""Assemble docs/media/demo_narrated.mp4 from docs/media/demo_script.md.

Runs inside the pe-narrate image (ffmpeg + piper), from the repo root:

    /opt/tts/bin/python docs/media/narrated/build.py

Inputs: the script, the tapes recorded into docs/media/.build/narrated/*.mp4 and the
cards in docs/media/.build/narrated/cards/*.png (all 1920x880).

1. Each caption line is synthesised separately (piper, offline), so its exact spoken
   length is known.
2. Timeline: a scene's segments (tape, cards) get the captions that belong to them; a
   segment lasts as long as its narration (plus lead-in/tail), and a scene at least its
   "Min". Everything is rounded to whole video frames, so audio and video stay in sync.
3. Subtitles (.srt) come from the same timeline, so captions match the voice exactly.
4. Video: each segment is fitted to its slot (a longer tape is sped up and labelled, a
   shorter one holds its last frame), padded with a 200 px caption band, concatenated,
   the subtitles are burned in, and the narration is muxed in.
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import wave
from dataclasses import dataclass, field
from pathlib import Path

from piper import PiperVoice

SCRIPT = Path("docs/media/demo_script.md")
BUILD = Path("docs/media/.build/narrated")
CARDS = BUILD / "cards"
OUT_MP4 = Path("docs/media/demo_narrated.mp4")
OUT_SRT = Path("docs/media/demo_narrated.srt")

W, H, BAND = 1920, 880, 200  # footage + caption band = 1920x1080
FPS = 30
BG = "0x1e1e2e"  # Catppuccin Mocha base, same as the terminal
LEAD, GAP, TAIL = 0.6, 0.45, 0.9  # seconds of silence around/between sentences
CARD_MIN = 5.0
MAX_SPEED = 6.0
VOICE = os.environ.get("PIPER_VOICE", "/opt/voices/en_US-lessac-medium.onnx")

# libass style for the burned-in captions. SRT is laid out on a 288-px-high canvas,
# scaled to the video: FontSize 12.5 ≈ 47 px, MarginV 16 ≈ 60 px from the bottom, i.e.
# inside the caption band. BorderStyle 3 = a box in OutlineColour (alpha 0x50 = ~70 %).
SUB_STYLE = ",".join(
    [
        "FontName=DejaVu Sans",
        "FontSize=12.5",
        "PrimaryColour=&H00FFFFFF",
        "OutlineColour=&H50000000",
        "BorderStyle=3",
        "Outline=1.2",
        "Shadow=0",
        "Alignment=2",
        "MarginV=16",
        "MarginL=30",
        "MarginR=30",
    ]
)


@dataclass
class Caption:
    text: str
    wav: Path
    duration: float = 0.0
    start: float = 0.0  # absolute, filled by the timeline


@dataclass
class Segment:
    kind: str  # "tape" | "card"
    name: str
    captions: list[Caption] = field(default_factory=list)
    duration: float = 0.0
    start: float = 0.0


@dataclass
class Scene:
    number: int
    title: str
    minimum: float
    segments: list[Segment]


def frames(seconds: float) -> float:
    return round(seconds * FPS) / FPS


def run(*args: str) -> str:
    # Fixed tool names (ffmpeg/ffprobe/fc-match) with arguments built here: S603 is moot.
    return subprocess.run(args, check=True, capture_output=True, text=True).stdout  # noqa: S603


def probe_duration(path: Path) -> float:
    out = run("ffprobe", "-v", "error", "-show_entries", "format=duration", "-of", "csv=p=0",
              str(path))  # fmt: skip
    return float(out.strip())


# ------------------------------------------------------------------------- script
def parse_script(voice: PiperVoice) -> list[Scene]:
    text = SCRIPT.read_text(encoding="utf-8")
    scenes: list[Scene] = []
    for block in re.split(r"^## ", text, flags=re.M)[1:]:
        header = block.splitlines()[0]
        match = re.match(r"Scene (\d+) · (.+)", header)
        if not match:
            continue
        number, title = int(match[1]), match[2].strip()
        footage_line = re.search(r"^Footage: (.+)$", block, re.M)
        minimum_line = re.search(r"^Min: ([\d.]+)$", block, re.M)
        if not footage_line or not minimum_line:
            raise ValueError(f"scene {number}: needs 'Footage:' and 'Min:' lines")
        segments = [
            Segment(kind=item.split()[0], name=item.split()[1])
            for item in (part.strip() for part in footage_line[1].split(","))
        ]
        lines = [ln[2:].strip() for ln in block.splitlines() if ln.startswith("- ")]
        captions = [
            Caption(line, BUILD / "tts" / f"s{number}_{i}.wav") for i, line in enumerate(lines)
        ]
        for caption in captions:
            synthesise(voice, caption)
        # One segment: it gets every caption. A tape followed by cards: the cards take
        # one caption each from the end, the tape the rest.
        cards = len(segments) - 1
        if cards == 0:
            segments[0].captions = captions
        else:
            segments[0].captions = captions[: len(captions) - cards]
            for segment, caption in zip(segments[1:], captions[-cards:], strict=True):
                segment.captions = [caption]
        scenes.append(Scene(number, title, float(minimum_line[1]), segments))
    return scenes


def synthesise(voice: PiperVoice, caption: Caption) -> None:
    caption.wav.parent.mkdir(parents=True, exist_ok=True)
    with wave.open(str(caption.wav), "wb") as out:
        voice.synthesize_wav(caption.text, out)
    with wave.open(str(caption.wav)) as wav:
        caption.duration = wav.getnframes() / wav.getframerate()


# ----------------------------------------------------------------------- timeline
def narration_length(segment: Segment) -> float:
    spoken = sum(c.duration for c in segment.captions)
    gaps = GAP * max(len(segment.captions) - 1, 0)
    return LEAD + spoken + gaps + TAIL


def lay_out(scenes: list[Scene]) -> float:
    t = 0.0
    for scene in scenes:
        for segment in scene.segments:
            floor = CARD_MIN if segment.kind == "card" else 0.0
            segment.duration = frames(max(narration_length(segment), floor))
        short = scene.minimum - sum(s.duration for s in scene.segments)
        if short > 0:  # the first segment (the footage) absorbs the extra time
            scene.segments[0].duration = frames(scene.segments[0].duration + short)
        for segment in scene.segments:
            segment.start = t
            cursor = t + LEAD
            for caption in segment.captions:
                caption.start = cursor
                cursor += caption.duration + GAP
            t = frames(t + segment.duration)
    return t


# ---------------------------------------------------------------------- subtitles
def srt_time(seconds: float) -> str:
    ms = round(seconds * 1000)
    h, ms = divmod(ms, 3_600_000)
    m, ms = divmod(ms, 60_000)
    s, ms = divmod(ms, 1000)
    return f"{h:02}:{m:02}:{s:02},{ms:03}"


def write_srt(scenes: list[Scene]) -> None:
    captions = [c for sc in scenes for seg in sc.segments for c in seg.captions]
    cues = []
    for i, caption in enumerate(captions):
        end = caption.start + caption.duration + 0.3
        if i + 1 < len(captions):
            end = min(end, captions[i + 1].start - 0.05)
        cues.append(f"{i + 1}\n{srt_time(caption.start)} --> {srt_time(end)}\n{caption.text}\n")
    OUT_SRT.write_text("\n".join(cues), encoding="utf-8")


# -------------------------------------------------------------------------- audio
def write_narration(scenes: list[Scene], total: float, path: Path) -> None:
    first = next(c for sc in scenes for seg in sc.segments for c in seg.captions)
    with wave.open(str(first.wav)) as wav:
        rate, width, channels = wav.getframerate(), wav.getsampwidth(), wav.getnchannels()
    samples = bytearray(round(total * rate) * width * channels)  # silence
    for scene in scenes:
        for segment in scene.segments:
            for caption in segment.captions:
                with wave.open(str(caption.wav)) as wav:
                    pcm = wav.readframes(wav.getnframes())
                offset = round(caption.start * rate) * width * channels
                samples[offset : offset + len(pcm)] = pcm
    with wave.open(str(path), "wb") as out:
        out.setnchannels(channels)
        out.setsampwidth(width)
        out.setframerate(rate)
        out.writeframes(bytes(samples[: round(total * rate) * width * channels]))


# -------------------------------------------------------------------------- video
def font_file() -> str:
    return run("fc-match", "-f", "%{file}", "DejaVu Sans:bold").strip()


def render_segment(segment: Segment, index: int) -> Path:
    out = BUILD / "segments" / f"{index:02}_{segment.name}.mp4"
    out.parent.mkdir(parents=True, exist_ok=True)
    band = f"pad={W}:{H + BAND}:0:0:color={BG},format=yuv420p"
    dur = f"{segment.duration:.3f}"
    if segment.kind == "card":
        src = CARDS / f"{segment.name}.png"
        inputs = ["-loop", "1", "-framerate", str(FPS), "-t", dur, "-i", str(src)]
        vf = f"scale={W}:{H},{band}"
        note = "card"
    else:
        src = BUILD / f"{segment.name}.mp4"
        length = probe_duration(src)
        speed = min(length / segment.duration, MAX_SPEED) if length > segment.duration else 1.0
        filters = [f"fps={FPS}", f"scale={W}:{H}:force_original_aspect_ratio=decrease",
                   f"pad={W}:{H}:(ow-iw)/2:(oh-ih)/2:color={BG}"]  # fmt: skip
        if speed > 1.0:
            filters.append(f"setpts=PTS/{speed:.4f}")
            if speed > 1.1:
                label = f"{speed:.1f}x speed".replace(".0x", "x")
                filters.append(
                    f"drawtext=fontfile={font_file()}:text='{label}':fontsize=30:"
                    f"fontcolor=0xf9e2af:box=1:boxcolor=0x11111b@0.8:boxborderw=12:"
                    f"x=w-tw-36:y=30"
                )
        filters.append(f"tpad=stop_mode=clone:stop_duration={segment.duration:.3f}")
        filters.append(band)
        inputs = ["-i", str(src)]
        vf = ",".join(filters)
        note = f"tape {length:.1f}s -> {segment.duration:.1f}s (speed {speed:.2f})"
    run("ffmpeg", "-y", "-v", "error", *inputs, "-vf", vf, "-t", dur, "-r", str(FPS), "-an",
        "-c:v", "libx264", "-preset", "veryfast", "-crf", "16", str(out))  # fmt: skip
    print(f"  segment {index:02} {segment.name:<14} {segment.duration:6.2f}s  {note}")
    return out


def main() -> None:
    voice = PiperVoice.load(VOICE)
    scenes = parse_script(voice)
    total = lay_out(scenes)
    write_srt(scenes)
    narration = BUILD / "narration.wav"
    write_narration(scenes, total, narration)

    parts: list[Path] = []
    for scene in scenes:
        length = sum(s.duration for s in scene.segments)
        start = scene.segments[0].start
        print(f"scene {scene.number} {scene.title}: {length:.1f}s from {start:.1f}s")
        for segment in scene.segments:
            parts.append(render_segment(segment, len(parts)))

    concat_list = BUILD / "segments.txt"
    concat_list.write_text("".join(f"file '{p.resolve()}'\n" for p in parts), encoding="utf-8")
    joined = BUILD / "joined.mp4"
    run("ffmpeg", "-y", "-v", "error", "-f", "concat", "-safe", "0", "-i", str(concat_list),
        "-c", "copy", str(joined))  # fmt: skip

    subtitles = f"subtitles={OUT_SRT}:force_style='{SUB_STYLE}'"
    fades = f"fade=t=in:st=0:d=0.6,fade=t=out:st={total - 0.8:.2f}:d=0.8"
    run("ffmpeg", "-y", "-v", "error", "-i", str(joined), "-i", str(narration),
        "-vf", f"{subtitles},{fades}", "-af", f"afade=t=out:st={total - 0.8:.2f}:d=0.8",
        "-t", f"{total:.3f}", "-c:v", "libx264", "-preset", "slow", "-crf", "24",
        "-pix_fmt", "yuv420p", "-r", str(FPS), "-c:a", "aac", "-b:a", "128k",
        "-movflags", "+faststart", str(OUT_MP4))  # fmt: skip

    timeline = [
        {
            "scene": sc.number,
            "title": sc.title,
            "segments": [
                {"name": s.name, "start": round(s.start, 2), "duration": s.duration}
                for s in sc.segments
            ],
        }
        for sc in scenes
    ]
    (BUILD / "timeline.json").write_text(json.dumps(timeline, indent=2), encoding="utf-8")
    size = OUT_MP4.stat().st_size / 1e6
    print(f"{OUT_MP4}: {probe_duration(OUT_MP4):.1f}s, {size:.1f} MB; captions: {OUT_SRT}")


if __name__ == "__main__":
    main()
