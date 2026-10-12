"""One hoanghamobile category per locked, streaming job."""
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))
sys.path.insert(0, str(PROJECT_ROOT.parent))
from config.categories import CATEGORIES
from common.cli import build_parser as common_parser, parse_command, positive, nonnegative


def build_parser():
    parser = common_parser("hoanghamobile")
    parser.add_argument("--parse-only", action="store_true")
    parser.add_argument("--max-products", type=nonnegative, default=0)
    parser.add_argument("--listing-only", action="store_true")
    parser.add_argument("--timeout", type=positive, default=30)
    parser.add_argument("--max-retries", type=nonnegative, default=3)
    parser.add_argument("--delay-ms", type=nonnegative, default=1000)
    return parser


def main():
    parser = build_parser()
    args = parse_command(parser, CATEGORIES, "hoanghamobile", default_max_pages=10)
    if args is None:
        return 0
    if args.max_retries > 3:
        parser.error("--max-retries cannot exceed 3")
    from common.runtime import execute
    return execute("hoanghamobile", args, PROJECT_ROOT)


if __name__ == "__main__":
    raise SystemExit(main())
