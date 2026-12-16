"""Compare old and current estimates on the same locally captured P2 requests."""

import json
import sys
from pathlib import Path
from statistics import median
from time import perf_counter_ns

ROOT = Path(__file__).resolve().parents[1]


def main():
    sys.path.insert(0, str(ROOT / "backend"))
    from app.agent.model_wire import character_wire_estimate, wire_input_size

    def report(label, wire):
        elapsed, shadow_elapsed = [], []
        for _ in range(100):
            started = perf_counter_ns()
            size = wire_input_size(wire)
            measured = perf_counter_ns()
            shadow = character_wire_estimate(wire)
            elapsed.append(measured - started)
            shadow_elapsed.append(perf_counter_ns() - measured)
        print(
            label,
            "wire bytes",
            size.wire_bytes,
            "enforced",
            size.estimated_tokens,
            "shadow",
            shadow,
            "median us enforced/shadow",
            round(median(elapsed) / 1000, 1),
            round(median(shadow_elapsed) / 1000, 1),
        )

    for policy in ("full", "p1", "rolling"):
        capture = ROOT / ".tmp" / "p2-evidence" / f"experiment-real-{policy}-followup.json"
        if not capture.is_file():
            print("Missing local capture", capture.name)
            continue
        for index, row in enumerate(json.loads(capture.read_text(encoding="utf-8"))):
            wire = {key: row[key] for key in ("messages", "tools") if key in row}
            report(f"{policy}-{index}", wire)

    samples = {
        "chinese-unknown": "这是中文计量样本，包含标点和表情。🙂" * 80,
        "code-unknown": "def sample(value):\n    return value.split('\\t')\n" * 60,
        "json-unknown": json.dumps({"values": ['甲\\路径\t"引号"'] * 90}, ensure_ascii=False),
        "long-result-unknown": "第 3 页：Mixed evidence and code results.\n" * 400,
    }
    for label, content in samples.items():
        report(
            label,
            {
                "messages": [
                    {"role": "system", "content": "Summarize the evidence."},
                    {"role": "tool", "tool_call_id": "fixture", "content": content},
                ]
            },
        )


if __name__ == "__main__":
    main()
