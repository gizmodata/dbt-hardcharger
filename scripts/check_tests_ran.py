"""Fail unless every test file ran: check_tests_ran.py REPORT.xml (from pytest --junitxml).

pytest is content when a file is not collected, or when everything in it was skipped or
deselected. CI is not: each tests/**/test_*.py must have at least one test that ran, and the
file_ingest tests, which need a server and an S3 gateway, must have no skipped one.
"""

import sys
import xml.etree.ElementTree as ElementTree
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def main() -> int:
    ran: Counter[str] = Counter()
    skipped: Counter[str] = Counter()
    for case in ElementTree.parse(source=sys.argv[1]).iter(tag="testcase"):
        # tests.functional.adapter.test_x, or with a class behind it
        parts = case.get(key="classname", default="").split(".")
        end = next((i for i, part in enumerate(parts) if part.startswith("test_")), None)
        if end is None:
            continue
        module = ".".join(parts[: end + 1])
        (skipped if case.find(path="skipped") is not None else ran)[module] += 1

    problems = []
    for path in sorted((ROOT / "tests").rglob(pattern="test_*.py")):
        module = ".".join(path.relative_to(ROOT).with_suffix(suffix="").parts)
        if not ran[module]:
            problems.append(f"{module}: no test ran")
        if skipped[module] and ".file_ingest." in module:
            problems.append(f"{module}: {skipped[module]} test(s) skipped")
    for problem in problems:
        print(f"::error::{problem}")
    print(f"{ran.total()} tests ran in {len(ran)} files, {skipped.total()} were skipped")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
