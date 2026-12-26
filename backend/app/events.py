import json


def encode_sse(event: dict) -> str:
    cursor = f"id: {event['seq']}\n" if "seq" in event else ""
    return (
        f"{cursor}event: {event['type']}\n"
        f"data: {json.dumps(event, ensure_ascii=False, separators=(',', ':'))}\n\n"
    )
