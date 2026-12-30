import asyncio
import re

import httpx
import pytest

import app.stats as stats

from .conftest import add_book, log_read

JPEG = b"\xff\xd8\xff\xe0 fake jpeg"


@pytest.fixture
def web(monkeypatch):
    """Serves covers from a dict of {url: (status, body)}; records requested URLs."""
    pages, requested = {}, []

    def handler(request):
        url = str(request.url)
        requested.append(url)
        if url not in pages:
            raise httpx.ConnectError("unreachable")
        status, body = pages[url]
        return httpx.Response(status, content=body)

    real_client = httpx.AsyncClient
    monkeypatch.setattr(stats.httpx, "AsyncClient",
                        lambda **kw: real_client(transport=httpx.MockTransport(handler), **kw))
    return pages, requested


def set_cover(db, title, url):
    db.execute("UPDATE books SET cover_url = ? WHERE title = ?", (url, title))
    db.commit()


def test_export_downloads_only_the_chosen_year(client, db, web):
    log_read(client, add_book(db, "This <Year>"), "2026-02-10", hours="3")
    log_read(client, add_book(db, "Last Year"), "2025-02-10", hours="3")

    resp = client.get("/stats/export?year=2026")
    assert resp.status_code == 200
    assert resp.headers["content-disposition"] == 'attachment; filename="reading-stats-2026.html"'
    assert "This &lt;Year&gt;" in resp.text and "Last Year" not in resp.text


def test_export_is_self_contained(client, db, web):
    pages, _ = web
    pages["https://img.test/a.jpg"] = (200, JPEG)
    log_read(client, add_book(db, "Covered"), "2026-02-10", hours="3")
    set_cover(db, "Covered", "https://img.test/a.jpg")

    html = client.get("/stats/export?year=2026").text
    assert 'src="data:image/jpeg;base64,' in html
    assert "<script" not in html and "<link" not in html
    assert not re.search(r'(src|href)="(?!data:)', html)


def test_print_view_opens_in_browser_and_prints(client, db):
    resp = client.get("/stats/export?year=2026&print=1")
    assert "content-disposition" not in resp.headers
    assert "window.print()" in resp.text and 'href="/stats?year=2026"' in resp.text


def test_export_survives_bad_covers(client, db, web):
    pages, _ = web
    pages["https://img.test/gone.jpg"] = (404, JPEG)
    pages["https://img.test/page.jpg"] = (200, b"<html>not an image</html>")
    pages["https://img.test/huge.jpg"] = (200, JPEG + b"0" * stats.MAX_COVER_BYTES)
    urls = [*pages, "https://img.test/unreachable.jpg", "http://[bad", "/static/../main.py", "/static/placeholder.png", ""]
    for i, url in enumerate(urls):
        log_read(client, add_book(db, f"Book {i}"), "2026-02-10")
        set_cover(db, f"Book {i}", url)

    resp = client.get("/stats/export?year=2026")
    assert resp.status_code == 200
    assert "<img" not in resp.text
    assert all(f"Book {i}" in resp.text for i in range(len(urls)))


def test_slow_covers_do_not_hold_up_the_export(monkeypatch):
    async def never(client, url):
        await asyncio.sleep(60)

    monkeypatch.setattr(stats, "download_cover", never)
    monkeypatch.setattr(stats, "COVER_TOTAL_TIMEOUT", 0.05)
    assert asyncio.run(stats.fetch_covers(["https://img.test/a.jpg"])) == {}


def test_google_covers_use_the_thumbnail(web):
    pages, requested = web
    asyncio.run(stats.fetch_covers(["https://books.google.com/books/content?id=x&zoom=0"]))
    assert requested == ["https://books.google.com/books/content?id=x&zoom=1"]


def test_empty_year_and_unusual_logs_still_export(client, db, web):
    assert "No books logged for 1999" in client.get("/stats/export?year=1999").text
    ub = add_book(db, "Odd", author=None, pages=None)
    db.execute("INSERT INTO reading_logs (user_book_id, date_finished) VALUES (?, '2026-03-04')", (ub,))
    db.commit()
    html = client.get("/stats/export?year=2026").text
    assert "Mar 4" in html and "Unknown" in html


def test_stats_page_links_to_export_and_rounds_ratings(client, db):
    ub = add_book(db)
    for month, rating in enumerate(["4", "4", "3.5"], start=1):
        log_read(client, ub, f"2024-0{month}-01", rating=rating)
    html = client.get("/stats?year=2024").text
    assert "/stats/export?year=2024" in html
    assert "★ 3.8<" in html
