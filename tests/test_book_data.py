import re

import pytest

import app.database as database
import app.main as main
from app.utils import safe_html

from .conftest import add_book


def add_manual(client, **fields):
    data = {"title": "Dune", "author": "Frank Herbert", **fields}
    return client.post("/add_manual", data=data, follow_redirects=False)


def test_manual_add_keeps_details_left_blank(client, db):
    details = dict(subtitle="Sub", publisher="Pub", publication_year="1965", total_pages="600",
                   total_audio_minutes="1260", summary="Synopsis", series_name="Dune Saga", series_index="1",
                   goodreads_id="1", asin="B00", olid="OL1W", genres="SciFi")
    add_manual(client, **details)
    before = dict(db.execute("SELECT * FROM books").fetchone())
    assert before["summary"] == "Synopsis" and before["total_pages"] == 600

    add_manual(client)
    (after,) = db.execute("SELECT * FROM books").fetchall()
    assert dict(after) == before


def test_manual_add_still_updates_details_filled_in(client, db):
    add_manual(client, summary="Old", total_pages="100", genres="SciFi")
    add_manual(client, summary="New", total_pages="600")
    (row,) = db.execute("SELECT summary, total_pages, genres FROM books").fetchall()
    assert tuple(row) == ("New", 600, "SciFi")


def test_adding_result_without_ids(client, db, monkeypatch):
    async def fake_search(query, **kwargs):
        return [dict(source="Google", source_id="x1", title="T", author="A", cover="/static/placeholder.png",
                     pages=10, summary="", genres="", rating=0, year="2020", isbn=None, olid=None,
                     match_score=1, rank_score=1, content_score=1)]

    monkeypatch.setattr(main, "search_aggregated", fake_search)
    html = client.post("/api/search", data={"query": "T"}).text
    resp = client.post("/api/add_book", data=dict(re.findall(r'name="(\w+)" value="([^"]*)"', html)))

    assert resp.text == "✅ Added"
    assert tuple(db.execute("SELECT isbn13, olid FROM books").fetchone()) == (None, None)


def test_startup_repairs_none_text(data_dir):
    database.init_db()
    conn = database.get_db_connection()
    conn.execute("INSERT INTO books (google_id, title, isbn13, olid) VALUES ('a', 'None', 'None', 'None')")
    conn.execute("INSERT INTO books (google_id, title, isbn13, olid) VALUES ('b', 'B', '978', 'OL1W')")
    conn.commit()
    database.init_db()
    rows = [tuple(r) for r in conn.execute("SELECT title, isbn13, olid FROM books ORDER BY id")]
    conn.close()
    assert rows == [("None", None, None), ("B", "978", "OL1W")]


@pytest.mark.parametrize("raw, shown", [
    ("<p>A <b>bold</b><br>tale</p>", "<p>A <b>bold</b><br>tale</p>"),
    ('<p onclick="x()">Hi</p>', "<p>Hi</p>"),
    ("Hi<script>alert(1)</script> there", "Hi there"),
    ("<img src=x onerror=alert(1)>Hi", "Hi"),
    ('<a href="javascript:x()">link</a>', "link"),
    ("&lt;script&gt;alert(1)&lt;/script&gt;", "&lt;script&gt;alert(1)&lt;/script&gt;"),
    ("<scr<script>ipt>alert(1)", None),
    ("Salt & 3 < 4", "Salt &amp; 3 &lt; 4"),
    (None, ""),
])
def test_safe_html(raw, shown):
    result = str(safe_html(raw))
    assert not re.search(r"<(?!/?(p|br|b)>)", result)
    if shown is not None:
        assert result == shown


def test_book_page_summary_cannot_run_scripts(client, db):
    ub = add_book(db)
    db.execute("UPDATE books SET summary = '<b>Good</b><script>alert(1)</script>'")
    db.commit()
    html = client.get(f"/book/{ub}").text
    assert "<b>Good</b>" in html and "alert(1)" not in html
