"""Build and check short synthetic player fixtures. Requires FFmpeg with x264 and x265."""

import argparse
import array
import hashlib
import json
import math
from pathlib import Path
import shutil
import struct
import subprocess
import sys
import tempfile


ROOT = Path(__file__).resolve().parents[2] / ".artifacts/media26/av-fixtures"
RATE = 48_000
# Native FFmpeg channel order. LFE stays below the usual crossover frequency.
CHANNELS = {
    "5.1(side)": [("FL", 320), ("FR", 400), ("FC", 480), ("LFE", 60), ("SL", 640), ("SR", 720)],
    "7.1": [("FL", 320), ("FR", 400), ("FC", 480), ("LFE", 60),
            ("BL", 520), ("BR", 560), ("SL", 640), ("SR", 720)],
}
ASS = """[Script Info]
ScriptType: v4.00+
PlayResX: 640
PlayResY: 360

[V4+ Styles]
Format: Name, Fontname, Fontsize, PrimaryColour, SecondaryColour, OutlineColour, BackColour, Bold, Italic, Underline, StrikeOut, ScaleX, ScaleY, Spacing, Angle, BorderStyle, Outline, Shadow, Alignment, MarginL, MarginR, MarginV, Encoding
Style: Default,PingFang SC,32,&H00FFFFFF,&H000000FF,&H00000000,&H80000000,0,0,0,0,100,100,0,0,1,2,0,2,12,12,20,1

[Events]
Format: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text
Dialogue: 0,0:00:00.10,0:00:01.40,Default,,0,0,0,,中文测试：左右声道
Dialogue: 0,0:00:01.50,0:00:02.90,Default,,0,0,0,,{\\an8}切换音轨后仍有字幕
"""
FILES = ("channels-51.wav", "channels-71.wav", "surround-51.mp4", "hevc-4k.mp4",
         "high10.mp4", "multi-ass.mkv", "tail-index.mp4", "wrong-extension.mkv", "corrupt.mp4")


def require(condition, message):
    if not condition:
        raise ValueError(message)


def ffmpeg(*args):
    return subprocess.run([
        "ffmpeg", "-nostdin", "-hide_banner", "-loglevel", "error", "-xerror", "-n",
        "-filter_threads", "1", "-filter_complex_threads", "1", "-threads", "1", *args,
    ], check=True, stdout=subprocess.PIPE).stdout


def channel_file(path, layout):
    signals = []
    for i, (_, hz) in enumerate(CHANNELS[layout]):
        # Half-second slots, each with a 400 ms raised-cosine burst and quiet edges.
        t = f"(t-{i / 2 + 0.05:.2f})"
        signals.append(f"0.12*sin(2*PI*{hz}*t)*sin(PI*{t}/0.4)^2*between({t}\\,0\\,0.4)")
    source = f"aevalsrc={'|'.join(signals)}:s={RATE}:d={len(signals)/2}:c={layout}"
    ffmpeg("-f", "lavfi", "-i", source, "-c:a", "pcm_s16le", "-threads", "1", path)


def generate(root):
    channel_file(root / "channels-51.wav", "5.1(side)")
    channel_file(root / "channels-71.wav", "7.1")
    video = ["-f", "lavfi", "-i", "testsrc2=size=640x360:rate=24:duration=3"]
    h264 = ["-c:v", "libx264", "-preset", "veryfast", "-threads:v", "1", "-g", "24"]
    ffmpeg(*video, "-i", root / "channels-51.wav", *h264, "-c:a", "ac3", "-b:a", "448k",
           "-threads:a", "1", "-movflags", "+faststart", root / "surround-51.mp4")
    # Both 10-bit samples are SDR. No HDR transfer or Dolby Vision signaling is synthesized.
    color = ["-vf", "format=yuv420p10le,setparams=color_primaries=bt709:color_trc=bt709:colorspace=bt709"]
    tone = ["-f", "lavfi", "-i", "sine=frequency=880:sample_rate=48000:duration=3"]
    stereo = ["-ac", "2", "-c:a", "aac", "-threads:a", "1"]
    ffmpeg("-f", "lavfi", "-i", "testsrc2=size=3840x2160:rate=24:duration=1", *tone,
           "-t", "1", "-c:v", "libx265", "-threads:v", "1", "-preset", "ultrafast",
           "-x265-params", "pools=none:frame-threads=1:wpp=0:log-level=error",
           "-crf", "32", "-tag:v", "hvc1", *color, *stereo, root / "hevc-4k.mp4")
    ffmpeg(*video, *tone, "-t", "2", *h264, "-profile:v", "high10", *color,
           *stereo, root / "high10.mp4")
    # The regular non-fragmented muxer writes moov after mdat by default.
    ffmpeg("-i", root / "surround-51.mp4", *tone, "-map", "0:v", "-map", "1:a",
           "-c:v", "copy", *stereo, root / "tail-index.mp4")
    ass = root / "cues.ass"
    ass.write_text(ASS, encoding="utf-8")
    ffmpeg("-i", root / "tail-index.mp4", "-i", root / "surround-51.mp4", "-i", ass,
           "-map", "0:v", "-map", "0:a", "-map", "1:a", "-map", "2:s", "-c", "copy",
           "-metadata:s:a:0", "title=Stereo 880 Hz", "-metadata:s:a:1", "title=Channel ID 5.1",
           "-disposition:a:0", "default", "-disposition:a:1", "0",
           "-metadata:s:s:0", "language=chi", "-disposition:s:0", "default", root / "multi-ass.mkv")
    tail = root / "tail-index.mp4"
    shutil.copyfile(tail, root / "wrong-extension.mkv")
    # Lose the index and the end of a real video packet stream.
    data = tail.read_bytes()
    (root / "corrupt.mp4").write_bytes(data[:len(data) // 2])


def check_channels(path, layout, index=0):
    """Decode all channels together, preserving their native order, and check every slot."""
    signals = CHANNELS[layout]
    pcm = array.array("f")
    pcm.frombytes(ffmpeg("-i", path, "-map", f"0:a:{index}", "-c:a", "pcm_f32le",
                         "-threads", "1", "-f", "f32le", "-"))
    if sys.byteorder != "little":
        pcm.byteswap()
    count = len(signals)
    require(len(pcm) >= count * count * RATE // 2, f"{path.name}: short PCM")
    results = []
    for i, (channel, hz) in enumerate(signals):
        start = i * RATE // 2 + RATE // 10
        stop = start + RATE * 3 // 10
        lanes = [pcm[start * count + j:stop * count:count] for j in range(count)]
        rms = [math.sqrt(sum(x * x for x in samples) / len(samples)) for samples in lanes]
        other = max(value for j, value in enumerate(rms) if j != i)
        active = lanes[i]
        cycles = sum(a <= 0 < b for a, b in zip(active, active[1:]))
        require(rms[i] > 0.02 and other < rms[i] / 100 and abs(cycles - hz * 0.3) <= 1,
                f"{path.name} {channel}: {cycles} cycles, RMS {rms}")
        results.append(dict(channel=channel, hz=hz, slot_ms=i * 500, rms=round(rms[i], 6),
                            max_other_rms=round(other, 7)))
    return results


def boxes(data):
    pos = 0
    result = []
    while pos < len(data):
        size, tag = struct.unpack_from(">I4s", data, pos)
        if size == 1:
            size = struct.unpack_from(">Q", data, pos + 8)[0]
        require(8 <= size <= len(data) - pos, "invalid MP4 box length")
        result.append(tag.decode("ascii"))
        pos += size
    return result


def verify(root, name):
    path = root / name
    data = path.read_bytes()
    result = dict(file=name, size=len(data), sha256=hashlib.sha256(data).hexdigest())
    probe = subprocess.run(["ffprobe", "-v", "error", "-threads", "1", "-count_frames",
                            "-show_streams", "-show_format", "-of", "json", path],
                           capture_output=True, text=True)
    if name == "corrupt.mp4":
        good = (root / "tail-index.mp4").read_bytes()
        require(data == good[:len(good)//2] and probe.returncode != 0
                and "moov atom not found" in probe.stderr, "expected missing MP4 index")
        return dict(result, expected_error="moov atom not found")
    require(probe.returncode == 0 and not probe.stderr, f"{name}: {probe.stderr}")
    doc = json.loads(probe.stdout)
    streams = doc["streams"]
    video = [s for s in streams if s["codec_type"] == "video"]
    audio = [s for s in streams if s["codec_type"] == "audio"]
    subs = [s for s in streams if s["codec_type"] == "subtitle"]
    duration = float(doc["format"]["duration"])
    seconds = {"hevc-4k.mp4": 1, "high10.mp4": 2, "channels-71.wav": 4}.get(name, 3)
    require(abs(duration - seconds) < 0.06, f"{name}: duration {duration}")
    require(len(video) == int(not name.endswith(".wav")) and len(subs) == int(name == "multi-ass.mkv"),
            f"{name}: unexpected tracks")
    if video:
        v = video[0]
        expected = {"hevc-4k.mp4": ("hevc", "Main 10", "yuv420p10le", 3840, 2160),
                    "high10.mp4": ("h264", "High 10", "yuv420p10le", 640, 360)}
        actual = tuple(v[k] for k in ("codec_name", "profile", "pix_fmt", "width", "height"))
        require(actual == expected.get(name, ("h264", "High", "yuv420p", 640, 360))
                and int(v["nb_read_frames"]) == seconds * 24, f"{name}: {actual}")
        if name in expected:
            require(all(v.get(k) == "bt709" for k in ("color_transfer", "color_primaries", "color_space"))
                    and "dovi" not in str(v).lower(), f"{name}: expected BT.709 SDR")
        if name == "hevc-4k.mp4":
            require(v["codec_tag_string"] == "hvc1", name)
    stereo = ("aac", 2, "stereo")
    surround = ("ac3", 6, "5.1(side)")
    tracks = {"channels-51.wav": [("pcm_s16le", 6, "5.1(side)")],
              "channels-71.wav": [("pcm_s16le", 8, "7.1")],
              "surround-51.mp4": [surround], "multi-ass.mkv": [stereo, surround]}
    require([(s["codec_name"], s["channels"], s["channel_layout"]) for s in audio]
            == tracks.get(name, [stereo]) and all(int(s["sample_rate"]) == RATE for s in audio),
            f"{name}: unexpected audio layout")
    if name in ("channels-51.wav", "channels-71.wav", "surround-51.mp4"):
        result["channel_check"] = check_channels(path, audio[0]["channel_layout"])
    if name == "multi-ass.mkv":
        result["channel_check"] = check_channels(path, audio[1]["channel_layout"], 1)
        require(subs[0]["codec_name"] == "ass" and subs[0]["tags"]["language"] == "chi"
                and [s["disposition"]["default"] for s in audio] == [1, 0], name)
        text = ffmpeg("-i", path, "-map", "0:s:0", "-c:s", "copy", "-f", "ass", "-").decode()
        require("中文测试：左右声道" in text and "切换音轨后仍有字幕" in text, name)
    if name in ("tail-index.mp4", "wrong-extension.mkv"):
        result["boxes"] = boxes(data)
        require(result["boxes"].index("mdat") < result["boxes"].index("moov")
                and "mp4" in doc["format"]["format_name"].split(",")
                and data == (root / "tail-index.mp4").read_bytes(), name)
    keys = ("codec_type", "codec_name", "profile", "width", "height", "pix_fmt", "color_transfer",
            "nb_read_frames", "sample_rate", "channels", "channel_layout")
    return dict(result, duration=duration, container=doc["format"]["format_name"],
                streams=[{k: s[k] for k in keys if k in s} for s in streams])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, nargs="?", default=ROOT)
    parser.add_argument("--verify-only", action="store_true")
    args = parser.parse_args()
    root = args.output.resolve()
    manifest = root / "manifest.json"
    if args.verify_only:
        records = json.loads(manifest.read_text(encoding="utf-8"))["fixtures"]
        require(records == [verify(root, name) for name in FILES], "manifest mismatch")
    else:
        root.mkdir(parents=True, exist_ok=True)
        for name in (*FILES, manifest.name):
            require(not (root / name).exists() and not (root / name).is_symlink(),
                    f"{name} exists, use --verify-only or a new output directory")
        with tempfile.TemporaryDirectory(dir=root) as tmp:
            stage = Path(tmp)
            generate(stage)
            records = [verify(stage, name) for name in FILES]
            version = subprocess.check_output(["ffmpeg", "-version"], text=True).splitlines()[0]
            report = dict(ffmpeg=version, dolby_vision="untested", fixtures=records)
            (stage / manifest.name).write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
            for name in (*FILES, manifest.name):
                (stage / name).rename(root / name)
    for record in records:
        print(record["file"], record["size"], record.get("expected_error", "verified"))


if __name__ == "__main__":
    main()
