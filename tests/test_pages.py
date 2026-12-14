"""The man and HTML pages are what pandoc makes from docs/observer-pattern.rst, docs/man.lua setting the man page's lists
compactly; `make docs` writes them."""

import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parent.parent
# A home folder, a mail address, an IPv4 address outside the documentation ranges of RFC 5737
PRIVATE = re.compile(r"/(?:home|Users)/[a-z_][a-z0-9._-]*|[A-Za-z0-9._%+-]+@[a-z0-9-]+(?:\.[a-z0-9-]+)*\.[a-z]{2,}"
                     r"|\b(?!192\.0\.2\.|198\.51\.100\.|203\.0\.113\.)\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}\b")


def pandoc(source: str, *args: str) -> str:
    """The RST SOURCE as pandoc writes it with ARGS; a warning fails."""
    done = subprocess.run(["pandoc", "-f", "rst", "-s", *args], input=source, capture_output=True, text=True)
    assert done.returncode == 0 and not done.stderr, done.stderr
    return done.stdout


def test_the_committed_pages_are_the_ones_pandoc_makes_from_the_rst():
    source = (REPO / "docs/observer-pattern.rst").read_text()
    made = {"man/observer-pattern.7": pandoc(source, "-t", "man", "-V", "pandoc-version=", "--lua-filter",
                                   str(REPO / "docs/man.lua")),
            "site/observer-pattern/index.html": pandoc(source, "-t", "html5", "--template", str(REPO / "docs/template.html"),
                                             "--shift-heading-level-by=1")}
    for rel, wanted in made.items():
        if os.environ.get("OBSERVER_PATTERN_WRITE_DOCS"):
            (REPO / rel).parent.mkdir(parents=True, exist_ok=True)
            (REPO / rel).write_text(wanted)
        assert (REPO / rel).read_text() == wanted, f"{rel} is not what pandoc makes from docs/observer-pattern.rst; run make docs"


def test_the_page_holds_nothing_of_one_machine():
    found = PRIVATE.findall((REPO / "docs/observer-pattern.rst").read_text())
    assert not found, found


@pytest.mark.skipif(shutil.which("make") is None, reason="make not installed")
def test_make_install_takes_the_prefix_as_written(tmp_path: Path) -> None:
    """A PREFIX holding a space, both quotes, &, a backslash and | gets the man page, and nothing else is written."""
    prefix = tmp_path / "pre fix ' \" & \\ |"
    env = {name: value for name, value in os.environ.items() if name not in ("MAKEFLAGS", "DESTDIR", "MAN7DIR")}
    done = subprocess.run(["make", "-s", "-C", str(REPO), "install", f"PREFIX={prefix}"], capture_output=True,
                          text=True, env=env, timeout=60)
    assert done.returncode == 0, done.stderr
    assert (prefix / "share/man/man7/observer-pattern.7").read_bytes() == (REPO / "man/observer-pattern.7").read_bytes()
    assert sorted(path.name for path in tmp_path.iterdir()) == [prefix.name]
