"""
The README's Quick Start and the justfile recipes it uses fit together.
"""

import re
from pathlib import Path

from django.http.request import validate_host

from config.settings import local

ROOT = Path(__file__).resolve().parent.parent


def _recipe(name: str) -> str:
    """The body of a justfile recipe."""
    match = re.search(rf"^{name}\b[^\n]*:\n((?:[ \t]+[^\n]*\n?)+)", (ROOT / "justfile").read_text(), re.M)
    assert match, f"no recipe {name!r} in the justfile"
    return match.group(1)


def _quick_start() -> str:
    readme = (ROOT / "README.md").read_text()
    return readme.split("## Quick Start\n", 1)[1].split("\n## ", 1)[0]


def test_quick_start_uses_existing_recipes():
    recipes = set(re.findall(r"\bjust ([a-z][a-z-]*)", "\n".join(re.findall(r"```bash\n(.*?)```", _quick_start(), re.S))))

    assert {"migrate", "createsuperuser", "dev"} <= recipes
    for recipe in recipes:
        _recipe(recipe)


def test_dev_server_answers_at_the_address_it_prints_and_the_readme_names():
    match = re.search(r"runserver (?:(?P<host>[^:\s]+):)?(?P<port>\d+)", _recipe("dev"))
    assert match
    # runserver prints the host it binds to; without one that is 127.0.0.1
    host = match["host"] or "127.0.0.1"

    assert validate_host(host, local.ALLOWED_HOSTS), f"{host} is answered with HTTP 400"
    assert f"http://localhost:{match['port']}/" in _quick_start()
