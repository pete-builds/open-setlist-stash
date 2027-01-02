"""Encore bonus change date (ENCORE_BONUS_REDUCED_FROM). No DB required.

The resolver side (which bonus a real tick applies) is covered in
``test_resolve.py::test_run_tick_applies_the_encore_bonus_of_the_show_date``.
"""

from __future__ import annotations

from datetime import date

import pytest
from httpx import ASGITransport, AsyncClient
from jinja2 import Environment

from setlist_stash.config import Settings
from setlist_stash.deps import build_templates
from setlist_stash.email import build_provider
from setlist_stash.scoring import encore_bonus_for
from setlist_stash.server import build_app

CHANGE = date(2027, 1, 2)


@pytest.mark.parametrize("show", [date(2027, 1, 1), "2027-01-01"])
def test_shows_before_the_change_keep_the_old_bonus(show: date | str) -> None:
    assert encore_bonus_for(show, CHANGE) == 5


@pytest.mark.parametrize("show", [date(2027, 1, 2), "2027-01-02", date(2028, 6, 1)])
def test_shows_from_the_change_on_use_the_new_bonus(show: date | str) -> None:
    assert encore_bonus_for(show, CHANGE) == 3
    assert encore_bonus_for(show, None) == 5


def _env(change: date | None) -> Environment:
    cfg = Settings(encore_bonus_reduced_from=change)
    return build_templates(cfg, build_provider(cfg)).env


@pytest.mark.parametrize("path", ["/", "/about"])
async def test_rules_pages_note_the_change_only_when_set(path: str) -> None:
    for change in (CHANGE, None):
        app = build_app(Settings(encore_bonus_reduced_from=change))
        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as client:
            html = (await client.get(path)).text
        assert ("5 points total" in html) is (change is not None)
        assert ("shows from January 2, 2027 on" in html) is (change is not None)
        assert ("<strong>+5</strong>" in html) is (change is None)


def test_live_board_states_the_bonus_of_its_own_show() -> None:
    template = _env(CHANGE).get_template("_live_board.html")
    for day, bonus in ((date(2027, 1, 1), 5), (CHANGE, 3)):
        html = template.render(
            show_date=day.isoformat(),
            rows=[{"handle": "a", "score": 2, "picks": [], "encore_slug": None}],
            any_scored=True,
            resolved=True,
        )
        assert f"correct encore call is +{bonus}." in html


def _content(change: date | None, name: str, **ctx: object) -> str:
    """Render only a page's content block, so base.html needs no request."""
    template = _env(change).get_template(name)
    return "".join(template.blocks["content"](template.new_context(ctx)))


def test_pick_form_announces_the_new_scoring_only_for_affected_shows() -> None:
    for day, bonus in ((date(2027, 1, 1), 5), (CHANGE, 3)):
        html = _content(
            CHANGE,
            "predict.html",
            show={"show_date": day},
            lock={"is_locked": False},
            form_values={},
        )
        assert f"encore call (+{bonus} if it lands" in html
        assert ("New scoring:" in html) is (bonus == 3)


def test_profile_history_states_both_bonuses() -> None:
    ctx = {"found": True, "profile_handle": "a", "history": [{"picks": []}]}
    changed = _content(CHANGE, "u_profile.html", **ctx)
    assert "+3 (+5 for shows before January 2, 2027)." in changed
    assert "encore call is +5." in _content(None, "u_profile.html", **ctx)
