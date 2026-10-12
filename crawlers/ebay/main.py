"""Legacy entrypoint for the same locked eBay module runtime."""
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(PROJECT_ROOT))
sys.path.insert(0, str(PROJECT_ROOT.parent))
from config.categories import CATEGORIES
from common.cli import build_parser, parse_command, positive, nonnegative


def main():
    parser = build_parser("ebay")
    parser.add_argument("--max-items-per-keyword", type=positive)
    parser.add_argument("--parse-only", action="store_true")
    parser.add_argument("--delay-ms", type=nonnegative, default=1000)
    args = parse_command(parser, CATEGORIES, "ebay", default_max_pages=50)
    if args is None:
        return 0
    from common.runtime import execute
    return execute("ebay", args, PROJECT_ROOT)


if __name__ == "__main__":
    raise SystemExit(main())
