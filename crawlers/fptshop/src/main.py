"""One fptshop category per locked, streaming job."""
import sys
import os
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))
sys.path.insert(0, str(PROJECT_ROOT.parent))
from config.categories import CATEGORIES
from common.cli import build_parser as common_parser, parse_command, positive, nonnegative


def _int_env(name, default):
    try:
        return max(0, int(os.getenv(name, str(default))))
    except ValueError:
        return default


def build_parser():
    parser = common_parser("fptshop")
    parser.add_argument("--parse-only", action="store_true")
    parser.add_argument("--max-products", type=nonnegative, default=_int_env('MAX_PRODUCTS', 0))
    parser.add_argument("--delay-ms", type=nonnegative, default=1000)
    parser.add_argument('--listing-transport', choices=('auto', 'browser', 'http'), default='auto')
    parser.add_argument('--timeout', type=positive, default=30)
    parser.add_argument('--max-retries', type=nonnegative, default=3)
    return parser


def main():
    parser = build_parser()
    args = parse_command(parser, CATEGORIES, "fptshop", default_max_pages=_int_env('MAX_PAGES', 10) or 10)
    if args is None:
        return 0
    from common.runtime import execute
    return execute("fptshop", args, PROJECT_ROOT)


if __name__ == "__main__":
    raise SystemExit(main())
