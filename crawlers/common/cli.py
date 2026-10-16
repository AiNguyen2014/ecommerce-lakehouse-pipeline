"""Shared CLI; imports only the standard library and pure category data.

parse_command returns None for discovery/dry-run, otherwise validated arguments.
Unsupported future-phase options fail before any crawler runtime is imported.
"""
import argparse
import json
import re
import sys
import os
from datetime import datetime, timezone
from pathlib import Path

from .config import validate_categories


def positive(value):
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError("Must be greater than zero")
    return number


def nonnegative(value):
    number = int(value)
    if number < 0:
        raise argparse.ArgumentTypeError("Must be nonnegative")
    return number


def segment(value):
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", value):
        raise argparse.ArgumentTypeError("Invalid batch identifier")
    return value


class CommandParser(argparse.ArgumentParser):
    def error(self, message):
        self.print_usage(sys.stderr)
        self.exit(1, f"{self.prog}: error: {message}\n")


def build_parser(source, *, positional=False):
    parser = CommandParser(description=f"Crawl one {source} category per invocation")
    parser.add_argument("--category")
    if positional:
        parser.add_argument("legacy_category", nargs="?", help="Legacy alias for --category")
    parser.add_argument("--list-categories", action="store_true")
    parser.add_argument("--tier", choices=["daily", "weekly", "monthly"])
    parser.add_argument("--json", action="store_true")
    parser.add_argument("--dry-run", action="store_true", help="Validate and print plan without I/O")
    parser.add_argument("--mode", choices=["auto", "full", "incremental"], default="auto",
                        help="auto/full stream a bounded snapshot; incremental requires source support")
    parser.add_argument("--start-page", type=positive, default=1)
    parser.add_argument("--end-page", type=positive, help="Inclusive final listing page")
    parser.add_argument("--max-pages", type=positive)
    parser.add_argument("--until-end", action="store_true", help="All pages/products; requires verified terminal evidence")
    parser.add_argument("--max-memory-mb", type=positive, default=None, help="Process-tree RSS limit, default 1500 MB")
    parser.add_argument("--min-free-disk-gb", type=float, default=2.0, help="Minimum free disk before/after each page")
    parser.add_argument("--batch-id", type=segment, help="UTC YYYYMMDDTHHMMSS, optional Z")
    parser.add_argument("--run-id", type=segment, help="Legacy batch identifier alias")
    parser.add_argument("--batch-date", help="Legacy UTC YYYY-MM-DD")
    parser.add_argument("--output-root", type=Path, help="Processed batch root for this source")
    parser.add_argument("--data-root", type=Path,
                        default=Path(os.getenv('LAKEHOUSE_DATA_ROOT', str(Path(__file__).resolve().parents[2] / 'data'))),
                        help="Central raw, processed, state and log root (default: project/data)")
    parser.add_argument("--log-level", choices=["DEBUG", "INFO", "WARNING", "ERROR"], default="INFO")
    return parser


def parse_command(parser, categories, source, *, default_max_pages=None, argv=None, incremental_categories=()):
    validate_categories(categories)
    args = parser.parse_args(argv)
    if args.list_categories:
        inventory = {key: value for key, value in categories.items()
                     if args.tier is None or value["schedule_tier"] == args.tier}
        if args.json:
            print(json.dumps(inventory, ensure_ascii=True))
        else:
            for key, value in inventory.items():
                print(f"{key}\t{value['name']}\t{value['schedule_tier']}\tenabled={value['enabled']}")
        return None
    if args.tier or args.json:
        parser.error("--tier and --json require --list-categories")
    legacy = getattr(args, "legacy_category", None)
    if legacy and args.category and legacy != args.category:
        parser.error("Conflicting positional category and --category")
    args.category = args.category or legacy
    if not args.category or args.category == "all":
        parser.error("Select exactly one category with --category; 'all' is not supported")
    if args.category not in categories:
        parser.error("Unknown category; use --list-categories")
    entry = categories[args.category]
    if not entry["enabled"]:
        parser.error("Category is disabled in config/categories.py")
    if args.mode == "incremental":
        if args.category not in incremental_categories:
            parser.error("Incremental is not implemented for this source/category")
        if getattr(args, 'listing_only', False):
            parser.error("Incremental requires detail enrichment; --listing-only is incompatible")
        if getattr(args, 'parse_only', False):
            parser.error("Incremental pilot cannot adopt offline raw; retry its owned batch without --parse-only")
        if getattr(args, 'parse_only', False):
            parser.error("Incremental pilot cannot adopt offline raw; retry its owned batch without --parse-only")
    if getattr(args, 'state_path', None) is not None and args.mode != 'incremental':
        parser.error("--state-path requires --mode incremental")
    if getattr(args, 'max_retries', 0) > 3:
        parser.error("--max-retries cannot exceed 3")
    if args.end_page is not None and args.end_page < args.start_page:
        parser.error("--end-page must be >= --start-page")
    if not 0 <= args.min_free_disk_gb < float('inf'):
        parser.error("--min-free-disk-gb must be finite and nonnegative")
    if args.max_memory_mb is None:
        try:
            args.max_memory_mb = positive(os.getenv('MAX_MEMORY_MB', '1500'))
        except (ValueError, argparse.ArgumentTypeError):
            parser.error("MAX_MEMORY_MB must be a positive integer")
    if default_max_pages is None and (args.max_pages is not None or entry["max_pages"] is not None):
        parser.error("This source does not yet support --max-pages; awaits phase 2")
    args.max_pages = args.max_pages or entry["max_pages"] or default_max_pages
    if source == 'phongvu' and not args.until_end and (args.start_page != 1 or args.end_page not in (None, 1) or args.max_pages not in (None, 1)):
        parser.error("Phong Vu currently supports only page 1; no verified pagination contract")
    if args.max_pages is not None:
        args.end_page = min(args.end_page or args.start_page + args.max_pages - 1,
                            args.start_page + args.max_pages - 1)
    if getattr(args, 'max_clicks', None) is not None:
        args.end_page = min(args.end_page, args.start_page + args.max_clicks)
    if args.until_end:
        if source == 'ebay' or args.mode == 'incremental' or args.start_page != 1:
            parser.error('--until-end supports full Vietnam categories starting at page 1')
        if any(option.split('=',1)[0] in ('--max-pages','--end-page','--max-clicks')
               for option in (argv if argv is not None else sys.argv[1:])):
            parser.error('--until-end cannot be combined with page limits')
        args.max_pages = args.end_page = None
        if hasattr(args, 'max_products'):
            args.max_products = 0
        if hasattr(args, 'max_details'):
            args.max_details = None
    if args.batch_id and args.run_id and args.batch_id != args.run_id:
        parser.error("Conflicting --batch-id and --run-id")
    now = datetime.now(timezone.utc)
    args.run_id = args.batch_id or args.run_id or now.strftime("%Y%m%dT%H%M%SZ")
    if args.batch_id and not re.fullmatch(r"\d{8}T\d{6}Z?", args.batch_id):
        parser.error("--batch-id must be UTC YYYYMMDDTHHMMSS, optional Z")
    try:
        timestamp = datetime.strptime(args.run_id.rstrip("Z"), "%Y%m%dT%H%M%S")
    except ValueError:
        if args.batch_id:
            parser.error("Invalid UTC batch timestamp")
        timestamp = now
    date = timestamp.date().isoformat()
    if args.batch_date:
        try:
            parsed_date = datetime.strptime(args.batch_date, "%Y-%m-%d").date().isoformat()
        except ValueError:
            parser.error("--batch-date must be YYYY-MM-DD")
        if args.batch_id and parsed_date != date:
            parser.error("--batch-date must match the UTC date of --batch-id")
        date = parsed_date
    args.batch_date = date
    args.batch_id = args.run_id
    if args.dry_run:
        print(json.dumps({"source": source, "category": args.category, "config": entry,
                          "batch_id": args.batch_id, "ingest_date": date, "mode": args.mode,
                          "max_pages": args.max_pages, "start_page": args.start_page, "end_page": args.end_page,
                          "output_root": str(args.output_root) if args.output_root else None,
                          "max_memory_mb": args.max_memory_mb,
                          "memory_guard_implemented": True,
                          "incremental_state_implemented": args.category in incremental_categories,
                          "output_kind": 'catalog_snapshot' if args.until_end else 'incremental_delta' if args.mode == 'incremental' else 'bounded_snapshot'},
                         ensure_ascii=True))
        return None
    return args


def ensure_new_batch(raw_dir, output_dir, *, parse_only=False):
    """Protect historical data until atomic replay is implemented in phase 2."""
    if output_dir.exists() and any(output_dir.iterdir()):
        raise ValueError(f"Output batch already exists; select a new batch ID/output root: {output_dir}")
    if not parse_only and raw_dir.exists() and any(raw_dir.iterdir()):
        raise ValueError(f"Raw batch already exists; select a new batch ID: {raw_dir}")
