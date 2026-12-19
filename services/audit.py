import json
import logging
from datetime import UTC, datetime
from pathlib import Path

from observability.tracing import trace_id

logger = logging.getLogger(__name__)
AUDIT_PATH = Path("logs/predictions.jsonl")


def append_json_line(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as file:
        file.write(json.dumps(data, ensure_ascii=False) + "\n")


def write_prediction(item_id: int, result: bool, endpoint: str) -> None:
    try:
        append_json_line(
            AUDIT_PATH,
            {
                "trace_id": trace_id.get(),
                "timestamp": datetime.now(UTC).isoformat(),
                "item_id": item_id,
                "result": result,
                "endpoint": endpoint,
            },
        )
    except OSError:
        logger.exception("Could not write prediction audit for item_id=%s", item_id)
