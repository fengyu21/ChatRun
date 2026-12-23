"""Hold the real parse stdin open across a forced worker exit, or scan a private test root."""

import asyncio
import os
import sys
from pathlib import Path

from app.config import Settings
from app.workspace.cache_dirs import CacheDirectories
from app.workspace.pdf_files import PdfFiles

CHILD = """
from pathlib import Path
import sys, time
gate=Path(sys.argv[1])
(gate/'reading').touch()
deadline=time.monotonic()+30
while not (gate/'go').exists():
    assert time.monotonic()<deadline
    time.sleep(0.02)
(gate/'bytes').write_bytes(sys.stdin.buffer.read())
"""


async def main():
    mode, location = sys.argv[1:]
    base = Path(location)
    dirs = CacheDirectories(base, 1)
    if mode == "scan":
        dirs.maintain()
        return
    path = dirs.directory / ("run-" + "a" * 32 + "-1")
    dirs.create(path)
    pdf = path / ("b" * 32 + ".pdf")
    pdf.write_bytes((base / "fixture").read_bytes())
    os.utime(dirs.directory, (1, 1))
    (base / "active").write_text(str(pdf))
    if mode == "child":
        spawn = asyncio.create_subprocess_exec

        async def suspended(exe, *args, **kwargs):
            # Preserve PdfFiles.parse's stdin, isolation, environment and subprocess options.
            return await spawn(exe, "-I", "-c", CHILD, str(base), **kwargs)

        asyncio.create_subprocess_exec = suspended
        await PdfFiles(Settings(file_root=base, pdf_timeout=40), None).parse(pdf)
    else:
        await asyncio.sleep(35)


if __name__ == "__main__":
    asyncio.run(main())
