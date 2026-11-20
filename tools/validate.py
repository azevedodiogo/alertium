"""Validate collected logs after the experiment has finished."""

import argparse
from pathlib import Path
import sys


sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from tools.validation import validate_run


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--validate-publisher", nargs=3, action="append", required=True, metavar=("ID", "CONFIG", "LOG"))
    parser.add_argument("--validate-subscriber", nargs=3, action="append", required=True, metavar=("ID", "CONFIG", "LOG"))
    arguments = parser.parse_args()
    return validate_run(arguments.validate_publisher, arguments.validate_subscriber)


if __name__ == "__main__":
    raise SystemExit(main())
