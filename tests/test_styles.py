"""
Readability of the stylesheet: contrast in both themes (WCAG AA, 4.5:1) and
the rules that keep long names and messages in view.
"""

import re
from pathlib import Path

import pytest

CSS = (Path(__file__).parents[1] / "src/backups/static/css/styles.css").read_text()
STATUSES = ["active", "success", "paused", "pending", "disabled", "failed", "timeout", "running"]

LIGHT = dict(re.findall(r"--color-([\w-]+): (#\w{6});", CSS.split("/* Dark Theme */")[0]))
DARK = LIGHT | dict(re.findall(r"--color-([\w-]+): (#\w{6});", CSS.split("/* Dark Theme */")[1]))
THEMES = pytest.mark.parametrize("theme", [LIGHT, DARK], ids=["light", "dark"])


def _rgb(color):
    return [int(color[i : i + 2], 16) for i in (1, 3, 5)]


def _contrast(one, other):
    def luminance(rgb):
        parts = [c / 255 for c in rgb]
        parts = [c / 12.92 if c <= 0.03928 else ((c + 0.055) / 1.055) ** 2.4 for c in parts]
        return 0.2126 * parts[0] + 0.7152 * parts[1] + 0.0722 * parts[2]

    dark, light = sorted([luminance(one), luminance(other)])
    return (light + 0.05) / (dark + 0.05)


def _rule(selector):
    match = re.search(rf"(?:^|, ){re.escape(selector)}(?:, [^{{]*)? {{\n(.*?)\n}}", CSS, re.M | re.S)
    assert match, selector
    return match[1]


@THEMES
@pytest.mark.parametrize("status", STATUSES)
def test_status_and_links_are_readable(theme, status):
    rule = _rule(f".status-{status}")
    *tint, alpha = map(float, re.search(r"rgba\((.*?)\)", rule)[1].split(", "))
    background = _rgb(theme["surface"])
    # A history row with its links is tinted, and the badge in it once more.
    row = [t * alpha + b * (1 - alpha) for t, b in zip(tint, background)]
    assert _contrast(_rgb(theme["primary"]), row) >= 4.5
    background = [t * alpha + b * (1 - alpha) for t, b in zip(tint, row)]
    text = re.search(r"\n    color: var\(--color-([\w-]+)\)", rule)[1]
    assert _contrast(_rgb(theme[text]), background) >= 4.5


@THEMES
@pytest.mark.parametrize("button", ["primary", "danger"])
@pytest.mark.parametrize("state", ["", ":hover"])
def test_button_labels_are_readable(theme, button, state):
    color = re.search(r"background: var\(--color-([\w-]+)\)", _rule(f".btn-{button}{state}"))[1]
    assert _contrast([255, 255, 255], _rgb(theme[color])) >= 4.5


def test_links_use_the_theme_color():
    assert "color: var(--color-primary)" in _rule("a")


def test_long_names_wrap_and_leave_room_for_the_status():
    assert "overflow-wrap: anywhere" in _rule("body")
    assert "flex: none" in _rule(".status-badge")


def test_messages_stay_in_view():
    assert "position: sticky" in _rule(".messages")
