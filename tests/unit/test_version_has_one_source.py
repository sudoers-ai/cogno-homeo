"""The version is written once, in ``pyproject.toml``, and the changelog says the same number.

Another package asks for a version when it needs something that came with it. So a number is raised together
with its entry in the changelog, and what came after the last number has none to be asked by.
"""

from __future__ import annotations

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
CHANGELOG = (ROOT / "CHANGELOG.md").read_text(encoding="utf-8")

#: A heading with a number, which is a version, and not «Unreleased».
_NUMBERED = re.compile(r"(?m)^## (\d+\.\d+\.\d+)\b")


def _declared() -> str:
    """The one ``version`` of the ``[project]`` table. No tomllib: Python 3.10 does not have it."""
    text = (ROOT / "pyproject.toml").read_text(encoding="utf-8")
    table = text.split("[project]\n", 1)[1].split("\n[", 1)[0]
    found = re.findall(r'(?m)^version = "(\d+\.\d+\.\d+)"$', table)
    assert len(found) == 1, found
    return found[0]


def test_the_newest_version_of_the_changelog_is_the_one_of_the_package():
    assert _NUMBERED.findall(CHANGELOG)[0] == _declared()


def test_the_versions_of_the_changelog_go_down():
    numbers = [tuple(map(int, number.split("."))) for number in _NUMBERED.findall(CHANGELOG)]
    assert numbers == sorted(set(numbers), reverse=True)


def test_what_reads_the_vocabulary_has_a_version_to_ask_for():
    """The entry that brought it stands below a number, and it is the number the host guide gives."""
    before = CHANGELOG[:CHANGELOG.index("**`cogno_homeo.vocabulary`**")]
    first = _NUMBERED.findall(before)[-1:]
    assert first == ["0.1.3"]
    guide = (ROOT / "docs" / "HOST_INTEGRATION.md").read_text(encoding="utf-8")
    assert f"`cogno-homeo>={first[0]},<0.2`" in guide
