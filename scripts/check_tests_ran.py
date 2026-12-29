"""Fail unless every test ran, and ran once.

check_tests_ran.py COLLECTED REPORT.xml [REPORT.xml ...]

COLLECTED is the output of `pytest --collect-only -q`; the reports are those of all parts of the
suite (TEST_PART, see tests/conftest.py), from pytest --junitxml.

pytest is content when a file is not collected, or when everything in it was skipped or
deselected. CI is not: the reports must have as many tests as were collected and none twice, each
tests/**/test_*.py must have at least one test that ran, none may have failed, and the
file_ingest tests, which need a server and an S3 gateway, must have no skipped one.
"""

import re
import sys
import xml.etree.ElementTree as ElementTree
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def main() -> int:
    collected = re.search(
        pattern=r"^(\d+) tests collected", string=Path(sys.argv[1]).read_text(), flags=re.M
    )
    ran: Counter[str] = Counter()
    skipped: Counter[str] = Counter()
    seen: Counter[tuple[str, str]] = Counter()
    problems = []
    for report in sys.argv[2:]:
        for case in ElementTree.parse(source=report).iter(tag="testcase"):
            classname, name = (
                case.get(key="classname", default=""),
                case.get(key="name", default=""),
            )
            seen[classname, name] += 1
            if case.find(path="failure") is not None or case.find(path="error") is not None:
                problems.append(f"{classname}::{name}: failed")
            # tests.functional.adapter.test_x, or with a class behind it
            parts = classname.split(".")
            end = next((i for i, part in enumerate(parts) if part.startswith("test_")), None)
            if end is None:
                continue
            module = ".".join(parts[: end + 1])
            (skipped if case.find(path="skipped") is not None else ran)[module] += 1

    if not collected:
        problems.append("no number of collected tests")
    elif int(collected[1]) != len(seen):
        problems.append(f"{collected[1]} tests were collected, {len(seen)} are in the reports")
    problems += [f"{'::'.join(test)}: ran {n} times" for test, n in seen.items() if n > 1]
    for path in sorted((ROOT / "tests").rglob(pattern="test_*.py")):
        module = ".".join(path.relative_to(ROOT).with_suffix(suffix="").parts)
        if not ran[module]:
            problems.append(f"{module}: no test ran")
        if skipped[module] and ".file_ingest." in module:
            problems.append(f"{module}: {skipped[module]} test(s) skipped")
    for problem in problems:
        print(f"::error::{problem}")
    print(
        f"{ran.total()} tests ran in {len(ran)} files, {skipped.total()} were skipped, "
        f"in {len(sys.argv) - 2} report(s)"
    )
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
