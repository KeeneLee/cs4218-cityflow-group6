from pathlib import Path
import sys

path = Path("/app/replayer.py")
source = path.read_text()
loop = "enumerate(records)"
assert source.count(loop) == 1

if sys.argv[1] == "fixed":
    source = source.replace(loop, "enumerate(records[:40000])")
else:
    schedule = "started + i / rate - time.monotonic()"
    assert source.count(schedule) == 1
    source = source.replace(loop, "enumerate(records[:90000])")
    source = source.replace(
        schedule,
        "started + (i / 200 if i < 6000 else 30 + (i - 6000) / 1200 "
        "if i < 78000 else 90 + (i - 78000) / 200) - time.monotonic()",
    )

exec(compile(source, str(path), "exec"))
