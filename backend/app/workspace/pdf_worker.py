"""一次只解析一个输入。父进程通过只读标准输入文件句柄传入 PDF。"""

import io
import json
import logging
import os
import sys

MAX_PAGES = 2000
MAX_PAGES_PER_READ = 12
PAGE_RESERVE_BYTES = 100


def limit_memory(memory_mb):
    size = memory_mb * 1024 * 1024
    if os.name != "nt":
        import resource

        resource.setrlimit(resource.RLIMIT_AS, (size, size))
        return
    import ctypes
    from ctypes import wintypes

    class BasicLimits(ctypes.Structure):
        _fields_ = [
            ("per_process_time", ctypes.c_int64),
            ("per_job_time", ctypes.c_int64),
            ("flags", wintypes.DWORD),
            ("min_working_set", ctypes.c_size_t),
            ("max_working_set", ctypes.c_size_t),
            ("active_processes", wintypes.DWORD),
            ("affinity", ctypes.c_size_t),
            ("priority", wintypes.DWORD),
            ("scheduling", wintypes.DWORD),
        ]

    class Limits(ctypes.Structure):
        _fields_ = [
            ("basic", BasicLimits),
            ("io_counters", ctypes.c_uint64 * 6),
            ("process_memory", ctypes.c_size_t),
            ("job_memory", ctypes.c_size_t),
            ("peak_process_memory", ctypes.c_size_t),
            ("peak_job_memory", ctypes.c_size_t),
        ]

    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel.CreateJobObjectW.argtypes = [ctypes.c_void_p, wintypes.LPCWSTR]
    kernel.CreateJobObjectW.restype = wintypes.HANDLE
    kernel.GetCurrentProcess.restype = wintypes.HANDLE
    kernel.SetInformationJobObject.argtypes = [
        wintypes.HANDLE,
        ctypes.c_int,
        ctypes.c_void_p,
        wintypes.DWORD,
    ]
    kernel.AssignProcessToJobObject.argtypes = [wintypes.HANDLE, wintypes.HANDLE]
    job = kernel.CreateJobObjectW(None, None)
    limits = Limits()
    limits.basic.flags = 0x100  # JOB_OBJECT_LIMIT_PROCESS_MEMORY
    limits.process_memory = size
    if (
        not job
        or not kernel.SetInformationJobObject(job, 9, ctypes.byref(limits), ctypes.sizeof(limits))
        or not kernel.AssignProcessToJobObject(job, kernel.GetCurrentProcess())
    ):
        raise ctypes.WinError(ctypes.get_last_error())


def extract(reader, start, end, limit):
    total = len(reader.pages)
    if not total or total > MAX_PAGES:
        return {"error": "pdf_page_limit"}
    if start < 1 or end < start or start > total:
        return {
            "total_pages": total,
            "pages": [],
            "warnings": ["invalid_page_range"],
            "next_page": None,
            "suggested_range": {"start": 1, "end": total},
        }

    pages, warnings, used = [], [], 0
    for number in range(start, min(end, total, start + MAX_PAGES_PER_READ - 1) + 1):
        try:
            text = (reader.pages[number - 1].extract_text() or "").strip()
        except MemoryError:
            raise
        except Exception:
            warnings.append(f"page_{number}: extraction_failed")
            text = ""
        else:
            if not text:
                warnings.append(f"page_{number}: no_extractable_text")
        remaining = limit - used - PAGE_RESERVE_BYTES
        if remaining <= 0 or (pages and json_size(text) > remaining):
            break
        if json_size(text) > remaining:
            low, high = 0, min(len(text), remaining)
            while low < high:
                middle = (low + high + 1) // 2
                if json_size(text[:middle]) <= remaining:
                    low = middle
                else:
                    high = middle - 1
            text = text[:low]
            warnings.append(f"page_{number}: text_truncated")
        pages.append({"page": number, "text": text})
        used += json_size(text) + PAGE_RESERVE_BYTES
    next_page = start + len(pages)
    if next_page <= min(end, total):
        warnings.append("range_limited")
    return {
        "total_pages": total,
        "pages": pages,
        "warnings": warnings,
        "next_page": next_page if next_page <= total else None,
    }


def json_size(text):
    return len(json.dumps(text, ensure_ascii=False).encode("utf-8", errors="replace"))


def parse(start, end, limit):
    from pypdf import PdfReader

    source = io.BytesIO(sys.stdin.buffer.read(10_000_001))
    if source.read(5) != b"%PDF-":
        return {"error": "invalid_pdf"}
    source.seek(0)
    reader = PdfReader(source, strict=True)
    if reader.is_encrypted:
        return {"error": "encrypted_pdf"}
    total = len(reader.pages)
    if not total or total > MAX_PAGES:
        return {"error": "pdf_page_limit"}
    if start:
        return extract(reader, start, end, limit)
    # 上传检查文档结构，并探测首页是否需要文本版。
    text = (reader.pages[0].extract_text() or "").strip()
    return {"warnings": [] if text else ["page_1: no_extractable_text"]}


def main():
    memory, start, end, limit = map(int, sys.argv[1:])
    limit_memory(memory)
    logging.disable(logging.CRITICAL)
    try:
        result = parse(start, end, limit)
    except MemoryError:
        result = {"error": "pdf_resource_limit"}
    except ImportError:
        raise
    except Exception:
        result = {"error": "invalid_pdf"}
    content = json.dumps(result, ensure_ascii=True)
    sys.stdout.write(content)


if __name__ == "__main__":
    main()
