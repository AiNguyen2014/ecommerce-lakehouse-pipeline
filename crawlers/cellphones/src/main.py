"""One CellphoneS category per locked, streaming job."""
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))
sys.path.insert(0, str(PROJECT_ROOT.parent))
from config.categories import CATEGORIES
from common.cli import build_parser, parse_command, nonnegative, positive


def main():
    parser = build_parser("cellphones", positional=True)
    parser.add_argument("--parse-only", action="store_true")
    parser.add_argument("--listing-only", action="store_true")
    parser.add_argument("--enrich-details", action="store_true", help="Catalog only: optionally enrich rich API records from HTML detail pages")
    parser.add_argument("--delay-ms", type=nonnegative, default=1000)
    parser.add_argument("--max-details", type=nonnegative)
    parser.add_argument('--listing-transport', choices=('browser', 'http'), default='browser')
    parser.add_argument('--timeout', type=positive, default=25)
    parser.add_argument('--max-retries', type=nonnegative, default=0)
    parser.add_argument("--max-clicks", type=nonnegative, help="Legacy cap: at most clicks+1 listing chunks")
    args = parse_command(parser, CATEGORIES, "cellphones", default_max_pages=10)
    if args is None:
        return 0
    if args.max_clicks is not None:
        args.end_page = min(args.end_page, args.start_page + args.max_clicks)
    from common.runtime import execute
    return execute("cellphones", args, PROJECT_ROOT)


if __name__ == "__main__":
    raise SystemExit(main())
