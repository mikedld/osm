#!/usr/bin/env python3

import argparse
import sys
from pathlib import Path
from subprocess import TimeoutExpired, run
from traceback import format_exception

from impl.common import write_index


SCRIPTS = ("subestaciones.py",)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--index-only", action="store_true", help="Generate the index without running validations")
    args = parser.parse_args()
    base_dir = Path(__file__).parent
    write_index()
    if args.index_only:
        sys.exit(0)

    for script in SCRIPTS:
        try:
            result = run([sys.executable, script], check=False, capture_output=True, cwd=base_dir, text=True, timeout=600)  # noqa: S603
            exit_code = result.returncode
            output = result.stderr
        except TimeoutExpired as e:
            exit_code = "<timeout>"
            output = "".join(format_exception(e)).rstrip()
        if exit_code != 0:
            print(f"---\nScript '{script}' failed with exit code {exit_code}: {output}", file=sys.stderr)
