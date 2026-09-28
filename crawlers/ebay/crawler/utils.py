import csv
import json
import logging
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional


def ensure_directory(path: str | os.PathLike[str]) -> Path:
    directory = Path(path)
    directory.mkdir(parents=True, exist_ok=True)
    return directory


def utc_timestamp() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def setup_logger(log_dir: str | os.PathLike[str] = "logs", log_name: str = "ebay_crawler") -> logging.Logger:
    ensure_directory(log_dir)
    logger = logging.getLogger(log_name)
    logger.setLevel(logging.INFO)
    logger.propagate = False

    if not logger.handlers:
        file_path = Path(log_dir) / f"{log_name}_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}.log"
        formatter = logging.Formatter("%(asctime)s %(levelname)s %(message)s")
        file_handler = logging.FileHandler(file_path, encoding="utf-8")
        file_handler.setFormatter(formatter)
        logger.addHandler(file_handler)

        stream_handler = logging.StreamHandler()
        stream_handler.setFormatter(formatter)
        logger.addHandler(stream_handler)

    return logger


def save_json_file(file_path: str | os.PathLike[str], payload: Any) -> str:
    path = Path(file_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as file_obj:
        json.dump(payload, file_obj, ensure_ascii=False, indent=2)
    return str(path)


def save_csv_file(file_path: str | os.PathLike[str], records: List[Dict[str, Any]]) -> str:
    path = Path(file_path)
    path.parent.mkdir(parents=True, exist_ok=True)

    if not records:
        with path.open("w", encoding="utf-8", newline="") as file_obj:
            file_obj.write("")
        return str(path)

    fieldnames = list(records[0].keys())
    with path.open("w", encoding="utf-8", newline="") as file_obj:
        writer = csv.DictWriter(file_obj, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(records)
    return str(path)


def deduplicate_records(records: Iterable[Dict[str, Any]], item_key: str = "item_id") -> List[Dict[str, Any]]:
    seen: set[str] = set()
    unique_records: List[Dict[str, Any]] = []
    for record in records:
        item_id = record.get(item_key)
        if item_id is None:
            unique_records.append(record)
            continue
        if item_id in seen:
            continue
        seen.add(item_id)
        unique_records.append(record)
    return unique_records
