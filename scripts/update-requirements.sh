#!/usr/bin/env bash
# Regenerate the hash-pinned requirements from the version ranges in pyproject.toml:
#
#   requirements.txt       the dependencies of Kraken
#   requirements-test.txt  the tools, that run the tests and write _version.py (the groups "test" and "version")
#
#   scripts/update-requirements.sh            keep the current pins where pyproject.toml still allows them
#   scripts/update-requirements.sh --upgrade  move every pin to the newest allowed version
#
# Needs uv (https://docs.astral.sh/uv/): python -m pip install --group lock
set -euo pipefail

cd "$(dirname "$0")/.."

# The oldest Python the file has to work for is the lower bound of `requires-python` in pyproject.toml. Without it uv
# resolves for the interpreter that happens to run it and drops packages that only older versions need, so the result
# would depend on who regenerates the file.
MINIMUM_PYTHON="$(python3 - <<'PYTHON'
import re
import sys
import tomllib

with open("pyproject.toml", "rb") as pyproject:
    requires_python = tomllib.load(pyproject)["project"]["requires-python"]

lower_bounds = re.findall(r">=\s*(\d+(?:\.\d+)*)", requires_python)
if len(lower_bounds) != 1:
    sys.exit(f"Cannot read a single '>=' lower bound from requires-python = {requires_python!r} in pyproject.toml")
print(lower_bounds[0])
PYTHON
)"

COMMON_ARGUMENTS=(
    --generate-hashes
    --universal
    --python-version "${MINIMUM_PYTHON}"
    --quiet
    --custom-compile-command "scripts/update-requirements.sh"
    "$@"
)

uv pip compile pyproject.toml --output-file requirements.txt "${COMMON_ARGUMENTS[@]}"
# With the same versions of the packages, that are in both files
uv pip compile --group test --group version --constraint requirements.txt --output-file requirements-test.txt \
    "${COMMON_ARGUMENTS[@]}"
