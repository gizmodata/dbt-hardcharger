"""Fail unless this environment has exactly the lowest versions that pyproject.toml allows.

CI's lowest-dependencies job runs this with its environment's Python before the tests. Without
it, a floor that another package's requirement lifts would look tested and never be installed.
"""

import importlib.metadata
import sys
import tomllib
from pathlib import Path

from packaging.requirements import Requirement
from packaging.version import Version

ROOT = Path(__file__).resolve().parents[1]


def main() -> int:
    project = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]
    wrong = 0
    for line in project["dependencies"] + project["optional-dependencies"]["test"]:
        requirement = Requirement(requirement_string=line)
        floors = [s.version for s in requirement.specifier if s.operator in (">=", "~=", "==")]
        installed = importlib.metadata.version(distribution_name=requirement.name)
        ok = len(floors) == 1 and Version(version=installed) == Version(version=floors[0])
        wrong += not ok
        print(f"{'' if ok else '::error::'}{line}: installed {installed}")
    return 1 if wrong else 0


if __name__ == "__main__":
    sys.exit(main())
