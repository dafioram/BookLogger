"""Yearly reading statistics, and the self-contained snapshot built from them."""
import asyncio
import base64
import os
from urllib.parse import urlsplit

import httpx

from .utils import IS_REREAD_SQL

MONTH_LABELS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]

# --- YEARLY DATA (shared by the stats page and the snapshot) ---
def load_year_stats(conn, year):
    """Returns monthly totals, format counts and the chronological log for one year."""
    # 1. Monthly Data (Bar Charts)
    rows = conn.execute("""
        SELECT 
            strftime('%m', l.date_finished) as month,
            COUNT(CASE WHEN COALESCE(l.is_dnf, 0) = 0 THEN 1 END) as books,
            COUNT(CASE WHEN l.is_dnf = 1 THEN 1 END) as dnf,
            SUM(l.hours_read) as hours,
            SUM(CASE WHEN COALESCE(l.is_dnf, 0) = 0 THEN b.total_pages ELSE 0 END) as pages
        FROM reading_logs l
        JOIN user_books ub ON l.user_book_id = ub.id
        JOIN books b ON ub.book_id = b.id
        WHERE strftime('%Y', l.date_finished) = ?
        GROUP BY month
        ORDER BY month
    """, (str(year),)).fetchall()

    data_books = [0] * 12
    data_dnf = [0] * 12
    data_hours = [0] * 12
    data_pages = [0] * 12

    for r in rows:
        idx = int(r['month']) - 1
        data_books[idx] = r['books']
        data_dnf[idx] = r['dnf']
        data_hours[idx] = round(r['hours'] or 0, 1)
        data_pages[idx] = r['pages'] or 0

    # 2. Format Breakdown (Pie Chart)
    format_data = conn.execute("""
        SELECT format_consumed, COUNT(*) as count
        FROM reading_logs
        WHERE strftime('%Y', date_finished) = ?
        GROUP BY format_consumed
    """, (str(year),)).fetchall()

    # 3. Chronological Log List
    logs_rows = conn.execute(f"""
        SELECT 
            ub.id as book_id,
            b.title, 
            b.author, 
            b.cover_url, 
            b.cover_path,
            ub.effective_user_rating as user_rating,
            rl.date_finished, 
            rl.format_consumed, 
            rl.is_borrowed,
            rl.is_dnf,
            rl.hours_read,
            {IS_REREAD_SQL} as is_reread
        FROM reading_logs rl
        JOIN user_books ub ON rl.user_book_id = ub.id
        JOIN books b ON ub.book_id = b.id
        WHERE strftime('%Y', rl.date_finished) = ?
        ORDER BY rl.date_finished ASC, rl.id ASC
    """, (str(year),)).fetchall()

    logs = []
    for row in logs_rows:
        r = dict(row)
        if r.get('cover_path'): r['cover_url'] = r['cover_path']

        # Averages can be long decimals (e.g. 3.8333...), so round for display
        if r.get('hours_read') is not None:
            r['hours_read'] = round(r['hours_read'], 1)
        if r.get('user_rating') is not None:
            r['user_rating'] = round(r['user_rating'], 1)

        logs.append(r)

    return {
        "selected_year": year,
        "labels": MONTH_LABELS,
        "data_books": data_books,
        "data_dnf": data_dnf,
        "rereads": sum(1 for log in logs if log['is_reread'] and not log['is_dnf']),
        "data_hours": data_hours,
        "data_pages": data_pages,
        "format_labels": [row['format_consumed'] for row in format_data],
        "format_counts": [row['count'] for row in format_data],
        "logs": logs,
    }

# --- SNAPSHOT: FORMAT CHART ---
# Fixed order and colors, so a format looks the same in every year's snapshot
FORMAT_COLORS = {
    "Physical": "#2563eb",
    "Audible": "#10b981",
    "Kindle": "#9333ea",
    "Libby Audiobook": "#f59e0b",
    "Libby eBook": "#be185d",
    "Libby Physical": "#0891b2",
}

def format_slices(labels, counts):
    """Turns format counts into donut slices; start and percent are out of 100."""
    order = list(FORMAT_COLORS)
    pairs = sorted(zip(labels, counts), key=lambda p: order.index(p[0]) if p[0] in FORMAT_COLORS else len(order))
    total = sum(counts)
    slices, start = [], 0
    for label, count in pairs:
        percent = count / total * 100
        slices.append({
            "label": label or "Unknown",
            "count": count,
            "percent": percent,
            "start": start,
            "color": FORMAT_COLORS.get(label, "#64748b"),
        })
        start += percent
    return slices

# --- SNAPSHOT: COVERS ---
STATIC_DIR = os.path.join("app", "static")
MAX_COVER_BYTES = 2 * 1024 * 1024
COVER_REQUEST_TIMEOUT = 10  # seconds, per network operation
COVER_TOTAL_TIMEOUT = 30    # seconds, for all covers together
COVER_CONCURRENCY = 8

def image_mime(data):
    """Identifies an image from its first bytes; None for anything else (e.g. an error page)."""
    if data.startswith(b"\xff\xd8\xff"): return "image/jpeg"
    if data.startswith(b"\x89PNG\r\n\x1a\n"): return "image/png"
    if data.startswith((b"GIF87a", b"GIF89a")): return "image/gif"
    if data[:4] == b"RIFF" and data[8:12] == b"WEBP": return "image/webp"
    return None

def read_static_cover(url):
    root = os.path.realpath(STATIC_DIR)
    path = os.path.realpath(os.path.join(root, url.removeprefix("/static/")))
    if os.path.commonpath([root, path]) != root or not os.path.isfile(path): return None
    if os.path.getsize(path) > MAX_COVER_BYTES: return None
    with open(path, "rb") as f:
        return f.read()

async def download_cover(client, url):
    # Covers are saved at Google's full size (zoom=0). The snapshot shows them
    # small, so ask for the thumbnail to keep the file size down.
    if (urlsplit(url).hostname or "").startswith("books.google."):
        url = url.replace("zoom=0", "zoom=1")
    data = b""
    async with client.stream("GET", url) as resp:
        if resp.status_code != 200: return None
        async for chunk in resp.aiter_bytes():
            data += chunk
            if len(data) > MAX_COVER_BYTES: return None
    return data

async def fetch_covers(urls):
    """
    Returns {url: data URI} for the covers that could be loaded.
    Missing, slow or oversized covers are left out; the snapshot draws a
    placeholder for those instead of failing.
    """
    covers = {}
    limit = asyncio.Semaphore(COVER_CONCURRENCY)

    async with httpx.AsyncClient(timeout=COVER_REQUEST_TIMEOUT, follow_redirects=True) as client:
        async def load(url):
            try:
                if url.startswith("/static/"):
                    data = read_static_cover(url)
                elif url.startswith(("http://", "https://")):
                    async with limit:
                        data = await download_cover(client, url)
                else:
                    return
            except (httpx.HTTPError, httpx.InvalidURL, OSError, ValueError) as e:
                print(f"Snapshot cover skipped ({url}): {e!r}")
                return
            mime = image_mime(data or b"")
            if mime:
                covers[url] = f"data:{mime};base64,{base64.b64encode(data).decode()}"

        tasks = [asyncio.create_task(load(u)) for u in set(urls) if u and "placeholder" not in u]
        if tasks:
            _, pending = await asyncio.wait(tasks, timeout=COVER_TOTAL_TIMEOUT)
            for task in pending: task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
    return covers
