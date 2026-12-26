"""Generate two small, original, time-coded episodes for media integration tests."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import tempfile
from xml.etree import ElementTree as ET


def create(root: Path, episode: int, font: Path) -> dict:
    name = f"e{episode}"
    target = root / f"{name}.mp4"
    # The visible episode number and the tone frequency identify stale output independently.
    overlay = (
        f"drawtext=fontfile='{font}':text='E{episode}  frame %{{n}}  %{{pts}}':"
        f"fontsize=28:x=16:y=16:fontcolor=white:box=1:boxcolor={'blue' if episode == 1 else 'red'}"
    )
    subprocess.run([
        "ffmpeg", "-nostdin", "-v", "error", "-f", "lavfi", "-i",
        "testsrc2=duration=12:size=640x360:rate=30", "-f", "lavfi", "-i",
        f"sine=frequency={episode * 440}:duration=12:sample_rate=48000",
        "-af", r"volume=if(lt(mod(t\,1)\,0.08)\,1\,0):eval=frame", "-vf", overlay,
        "-c:v", "libx264", "-threads", "2", "-preset", "veryfast", "-g", "30",
        "-c:a", "aac", "-movflags", "+faststart", "-n", str(target),
    ], check=True)
    observed = json.loads(subprocess.check_output([
        "ffprobe", "-v", "error", "-count_frames", "-show_entries",
        "stream=codec_name,nb_read_frames,duration", "-of", "json", str(target)
    ]))["streams"]
    video, audio = observed
    if (video["codec_name"], video["nb_read_frames"], audio["codec_name"]) != ("h264", "360", "aac"):
        raise ValueError(observed)
    if any(abs(float(s["duration"]) - 12) > 0.03 for s in observed):
        raise ValueError(observed)
    comments = ET.Element("i")
    for second in (1, 4, 8, 11):
        node = ET.SubElement(comments, "d", p=f"{second},1,25,16777215,0,0,0,{episode * 100 + second}")
        node.text = f"第{episode}集 · {second}s"
    ET.ElementTree(comments).write(root / f"{name}.xml", encoding="utf-8", xml_declaration=True)
    (root / f"{name}.srt").write_text(
        f"1\n00:00:00,500 --> 00:00:11,500\n第{episode}集 · Episode {episode}\n", encoding="utf-8")
    return {"id": name, "name": f"Episode {episode}", "file": target.name, "size": target.stat().st_size,
            "sha256": hashlib.sha256(target.read_bytes()).hexdigest(), "duration": 12}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--font", type=Path, default=Path("/System/Library/Fonts/Monaco.ttf"))
    args = parser.parse_args()
    if args.output.exists() or not args.font.is_file():
        parser.error("provide a new output directory and an existing font")
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=args.output.parent) as tmp:
        stage = Path(tmp) / "episodes"
        stage.mkdir()
        items = [create(stage, episode, args.font.resolve()) for episode in (1, 2)]
        data = json.dumps({"items": items}, indent=2)
        (stage / "catalog.json").write_text(data + "\n", encoding="utf-8")
        stage.rename(args.output)
        print(data)


if __name__ == "__main__":
    main()
