"""Run from the repository root with the test environment configured.

python -m pytest -s -p scripts.diagnostics.pdf_timing backend/tests/test_multipage_pdf.py
"""

import asyncio
import time

import pytest


@pytest.fixture(autouse=True)
def measure_pdf_run(monkeypatch):
    import test_multipage_pdf as case
    from app.workspace.pdf_files import PdfFiles
    from conftest import headers

    parse = PdfFiles.parse
    started = time.perf_counter()
    times = []

    async def measured(self, *args, **kwargs):
        begin = time.perf_counter()
        try:
            return await parse(self, *args, **kwargs)
        finally:
            times.append(round(time.perf_counter() - begin, 3))

    async def diagnostic_wait(client, run_id):
        begin = time.perf_counter()
        async with asyncio.timeout(120):
            while True:
                response = await client.get(f"/runs/{run_id}", headers=headers())
                assert response.status_code == 200
                run = response.json()
                if run["state"] in {"succeeded", "failed", "cancelled"}:
                    print(
                        "state",
                        run["state"],
                        "wait_s",
                        round(time.perf_counter() - begin, 3),
                        "case_s",
                        round(time.perf_counter() - started, 3),
                        "parse_s",
                        times,
                        "parse_count",
                        len(times),
                        "parse_total_s",
                        round(sum(times), 3),
                    )
                    return run
                await asyncio.sleep(0.01)

    monkeypatch.setattr(PdfFiles, "parse", measured)
    monkeypatch.setattr(case, "wait_run", diagnostic_wait)
