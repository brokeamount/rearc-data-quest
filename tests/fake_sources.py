"""A tiny stand-in for download.bls.gov and the population API, served on localhost.

The files copy the real quirks: space-padded headers and values, CRLF line endings,
tab separators, a Q05 annual row and a series published as annual averages only.
"""

import json
import threading
from email.utils import formatdate
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

PAD = "        "


def tsv(*rows):
    return "".join("\t".join(row) + "\r\n" for row in rows).encode()


def observations(*rows):
    header = (f"series_id{PAD}", "year", "period", f"{PAD}value", "footnote_codes")
    return tsv(header, *[(f"{s}{PAD}", y, p, f"{PAD}{v}", "") for s, y, p, v in rows])


def code_table(code, label, *rows):
    return tsv((code, label), *rows)


CURRENT_ROWS = [
    ("PRS30006032", "2013", "Q01", "0.5"),
    ("PRS30006032", "2020", "Q01", "-7.0"),
]
ALL_ROWS = CURRENT_ROWS + [
    # 1995 sums to 3, 1996 sums to 7; the Q05 row must not be added in.
    ("PRS30006011", "1995", "Q01", "1"),
    ("PRS30006011", "1995", "Q02", "2"),
    ("PRS30006011", "1995", "Q05", "100"),
    ("PRS30006011", "1996", "Q01", "3"),
    ("PRS30006011", "1996", "Q02", "4"),
    # annual averages only
    ("PRS30006081", "2001", "Q05", "5"),
    ("PRS30006081", "2002", "Q05", "9"),
]
SERIES_HEADER = (
    f"series_id{PAD}",
    "sector_code",
    "class_code",
    "measure_code",
    "duration_code",
    "seasonal",
    "base_year",
    "footnote_codes",
    "series_title",
    "begin_year",
    "begin_period",
    "end_year",
    "end_period",
)


def series_row(series_id, measure="01"):
    return (
        f"{series_id}{PAD}",
        "3000",
        "6",
        measure,
        "1",
        "S",
        "-",
        "",
        "A title",
        "1995",
        "Q01",
        "2020",
        "Q01",
    )


def bls_files():
    return {
        "pr.data.0.Current": observations(*CURRENT_ROWS),
        "pr.data.1.AllData": observations(*ALL_ROWS),
        "pr.series": tsv(
            SERIES_HEADER,
            series_row("PRS30006011"),
            series_row("PRS30006032", measure="03"),
            series_row("PRS30006081"),
        ),
        "pr.sector": code_table("sector_code", "sector_name", ("3000", "Manufacturing")),
        "pr.class": code_table("class_code", "class_text", ("6", "All workers")),
        "pr.measure": code_table(
            "measure_code", "measure_text", ("01", "Employment"), ("03", "Hours worked")
        ),
        "pr.duration": code_table("duration_code", "duration_text", ("1", "% change")),
        "pr.seasonal": code_table("Seasonal_code", "Seasonal_text", ("S", "Seasonal Adjusted")),
    }


def population_body(years=range(2012, 2020)):
    data = [
        {
            "Nation ID": "01000US",
            "Nation": "United States",
            "Year": y,
            "Population": float(1000 + y - 2012),
        }
        for y in years
    ]
    return json.dumps({"data": data}).encode()


class FakeSources:
    def __init__(self):
        self.files = bls_files()
        self.population = population_body()
        self.requests = []  # (path, user agent, status)
        fake = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                status, body, etag = fake.respond(self.path, self.headers)
                fake.requests.append((self.path, self.headers["User-Agent"], status))
                self.send_response(status)
                if etag:
                    self.send_header("ETag", etag)
                    self.send_header("Last-Modified", formatdate(0, usegmt=True))
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        base = f"http://127.0.0.1:{self.server.server_port}"
        self.bls_url = f"{base}/pub/time.series/pr/"
        self.population_url = f"{base}/population"

    def respond(self, path, headers):
        if path.startswith("/pub/") and "@" not in (headers["User-Agent"] or ""):
            return 403, b"", None
        if path == "/population":
            return 200, self.population, None
        if path == "/pub/time.series/pr/":
            links = "".join(f'<A HREF="{path}{n}">{n}</A><br>' for n in self.files)
            parent = '<A HREF="/pub/time.series/">[To Parent Directory]</A>'
            return 200, f"<pre>{parent}{links}</pre>".encode(), None
        name = path.rsplit("/", 1)[-1]
        if name not in self.files:
            return 404, b"", None
        body = self.files[name]
        etag = f'"{hash(body)}"'
        if headers["If-None-Match"] == etag:
            return 304, b"", None
        return 200, body, etag

    def close(self):
        self.server.shutdown()
        self.server.server_close()
