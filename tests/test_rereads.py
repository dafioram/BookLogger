import re

import pytest

from .conftest import add_book, edit_log, log_ids, log_read


def flags(client):
    """{date: is_reread} from the dashboard's recent activity."""
    return {log["date_finished"]: bool(log["is_reread"]) for log in client.get("/").context["recent"]}


def badges(html):
    return re.findall(r"First Read(?=<)|Reread(?=<)", html)


def test_first_finish_then_rereads(client, db):
    ub = add_book(db)
    for date in ["2024-05-01", "2025-05-01", "2026-05-01"]:
        log_read(client, ub, date)
    assert flags(client) == {"2024-05-01": False, "2025-05-01": True, "2026-05-01": True}


def test_dnf_does_not_count_as_having_read_it(client, db):
    ub = add_book(db)
    log_read(client, ub, "2026-01-01", dnf=True)
    log_read(client, ub, "2026-02-01")
    log_read(client, ub, "2026-03-01", dnf=True)
    assert flags(client) == {"2026-01-01": False, "2026-02-01": False, "2026-03-01": True}
    # Newest first; the January DNF was never a read, so it gets no badge
    assert badges(client.get("/").text) == ["Reread", "First Read"]


def test_flags_follow_later_changes_to_the_log(client, db):
    ub = add_book(db)
    log_read(client, ub, "2026-05-01")
    log_read(client, ub, "2020-05-01")  # older session added afterwards
    assert flags(client) == {"2020-05-01": False, "2026-05-01": True}

    newer, older = log_ids(db, ub)
    edit_log(client, older, "2020-05-01", dnf=True)
    assert flags(client)["2026-05-01"] is False
    edit_log(client, older, "2020-05-01")
    client.post(f"/log/{older}/delete", follow_redirects=False)
    assert flags(client) == {"2026-05-01": False}


def test_same_day_sessions_use_the_order_logged(client, db):
    ub = add_book(db)
    log_read(client, ub, "2026-05-01")
    log_read(client, ub, "2026-05-01")
    newest, oldest = client.get("/").context["recent"]
    assert newest["is_reread"] and not oldest["is_reread"]


@pytest.mark.parametrize("url", ["/stats?year=2026", "/stats/export?year=2026"])
def test_year_views_know_about_earlier_years(client, db, url):
    old, new = add_book(db, "Old"), add_book(db, "New")
    log_read(client, old, "2020-01-01")
    log_read(client, old, "2026-01-01")
    log_read(client, new, "2026-02-01")
    log_read(client, new, "2026-03-01", dnf=True)

    resp = client.get(url)
    assert resp.context["rereads"] == 1  # the DNF isn't a finished reread
    assert "1 first-time · 1 reread<" in resp.text
    assert badges(resp.text) == ["Reread", "First Read", "Reread"]


def test_dashboard_badges_and_totals(client, db):
    one, two = add_book(db, "One"), add_book(db, "Two")
    log_read(client, one, "2026-01-01")
    log_read(client, two, "2026-01-02")
    html = client.get("/").text
    assert badges(html) == ["First Read", "First Read"] and "first-time" not in html

    log_read(client, one, "2026-01-03")
    log_read(client, one, "2026-01-04")
    html = client.get("/").text
    assert badges(html) == ["Reread", "Reread", "First Read", "First Read"]
    assert "2 first-time · 2 rereads<" in html


def test_book_page_has_no_badges(client, db):
    ub = add_book(db)
    log_read(client, ub, "2025-01-01")
    log_read(client, ub, "2026-01-01")
    assert badges(client.get(f"/book/{ub}").text) == []
