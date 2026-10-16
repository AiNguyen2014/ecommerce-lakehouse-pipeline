"""One phongvu category per locked, streaming job."""
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))
sys.path.insert(0, str(PROJECT_ROOT.parent))
from config.categories import CATEGORIES
from common.cli import build_parser as common_parser, parse_command, positive, nonnegative


def build_parser():
    parser = common_parser("phongvu")
    parser.add_argument("--parse-only", action="store_true")
    parser.add_argument("--timeout", type=positive, default=25)
    parser.add_argument("--max-retries", type=nonnegative, default=1)
    parser.add_argument("--delay-ms", type=nonnegative, default=1500)
    return parser


def main():
    parser = build_parser()
    args = parse_command(parser, CATEGORIES, "phongvu", default_max_pages=1)
    if args is None:
        return 0
    from common.runtime import execute
    return execute("phongvu", args, PROJECT_ROOT)


if __name__ == "__main__":
    raise SystemExit(main())
