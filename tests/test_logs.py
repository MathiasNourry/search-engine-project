import json
from pathlib import Path

from newsearch.monitoring.logs import get_logger, run_id_var, setup_logging


def test_json_lines_carry_run_id_and_extra(tmp_path: Path) -> None:
    """Each log line is JSON with the run_id and the caller's extra fields."""
    log_file = tmp_path / "run.jsonl"
    setup_logging("INFO", log_file)
    token = run_id_var.set("run-123")
    try:
        get_logger("fetch").info("fetch.ok", extra={"stage": "fetch", "host": "example.com", "duration_ms": 12.3})
    finally:
        run_id_var.reset(token)
    line = json.loads(log_file.read_text().strip().splitlines()[-1])
    assert line["event"] == "fetch.ok"
    assert line["run_id"] == "run-123"
    assert line["stage"] == "fetch"
    assert line["host"] == "example.com"
    assert line["ts"].endswith("Z")
