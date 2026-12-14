"""Run Minnesota SOS business-name searches (the index phase) for one shard of prefixes.

Usage: python search_prefixes.py chunks/<batch>/<shard>.txt out.jsonl.gz [--gap 2] [--minutes 55]
Chunk lines are "<Status>\\t<prefix>" (prefix may end in a space). One search every --gap seconds.
A search that returns >= SPLIT_AT rows, or that the portal drops as too big, is split here into prefix+c
children, which this job runs next (depth first). Output, one JSON line per prefix:
  {"p": prefix, "s": status, "st": "done"|"split"|"capped", "rows": [{guid,name,status,business_type,name_type}]}
and, when time runs out, {"p", "s", "st": "todo"} for every prefix not run yet (children included).
Blocks (403/429/503, short pages, or the small probe search failing too) back off up to 5 min; 30 min blocked stops.
parse_results/_text are copied from money-loops (moneyloops/collectors/mn_sos.py) so this runs with requests only.
"""
import argparse
import gzip
import html
import json
import re
import time
from collections import deque
from urllib.parse import quote

import requests

SEARCH = ("https://mblsportal.sos.mn.gov/Business/BusinessSearch?BusinessName={p}"
          "&IncludePriorNames=False&Status={s}&Type=BeginsWith")
PROBE = SEARCH.format(p="Zebra", s="Active")
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36"
SPLIT_AT = 440
CHILD = list("abcdefghijklmnopqrstuvwxyz0123456789 ")


def _text(s: str) -> str:
    s = re.sub(r"<br\s*/?>", "\n", s)
    s = re.sub(r"<[^>]+>", "", s)
    s = html.unescape(s).replace("–", "-").replace("—", "-").replace("\xa0", " ")
    return "\n".join(" ".join(l.split()) for l in s.split("\n") if l.strip()).strip()


def parse_results(page: str) -> list:
    out, seen = [], set()
    for row in re.findall(r"<tr[^>]*>(.*?)</tr>", page, flags=re.S):
        m = re.search(r'href="[^"]*filingGuid=([0-9a-fA-F-]{36})', row)
        if not m or m.group(1) in seen:
            continue
        seen.add(m.group(1))
        nm = re.search(r"<strong>(.*?)</strong>", row, flags=re.S)
        spans = [_text(x) for x in re.findall(r"<span>(.*?)</span>", row, flags=re.S)]
        name = _text(nm.group(1)) if nm else _text(re.search(r"<td[^>]*>(.*?)</td>", row, flags=re.S).group(1)).split("\n")[0]
        out.append({"guid": m.group(1), "name": name, "status": spans[0] if spans else None,
                    "business_type": spans[1] if len(spans) > 1 else None, "name_type": spans[2] if len(spans) > 2 else None})
    return out


class Client:
    def __init__(self, gap: float):
        self.gap, self.last = gap, 0.0
        self.new_session()

    def new_session(self):
        self.s = requests.Session()
        self.s.headers["User-Agent"] = UA

    def get(self, url: str):
        """(status, text) or (None, error name)."""
        time.sleep(max(0.0, self.gap - (time.time() - self.last)))
        self.last = time.time()
        try:
            r = self.s.get(url, timeout=(8, 90))
            return r.status_code, r.text
        except requests.RequestException as ex:
            return None, type(ex).__name__


def good(code, text) -> bool:
    return code == 200 and len(text) >= 500


def search(c: Client, p: str, s: str):
    """-> rows list, or None when the portal drops this result set as too big. Waits out blocks."""
    url = SEARCH.format(p=quote(p), s=s)
    blocked_since, backoff = None, 5
    while True:
        code, text = c.get(url)
        if good(code, text):
            return parse_results(text)
        if code not in (403, 429, 503):
            pc, pt = c.get(PROBE)                      # portal fine for a small search?
            if good(pc, pt) and parse_results(pt):
                code, text = c.get(url)                # one more try, then call it too big
                if good(code, text):
                    return parse_results(text)
                return None
        blocked_since = blocked_since or time.time()
        if time.time() - blocked_since > 1800:
            raise TimeoutError("blocked 30 min")
        print(f"  {s} {p!r} blocked ({code or text}); waiting {backoff}s", flush=True)
        time.sleep(backoff)
        backoff = min(backoff * 2, 300)
        c.new_session()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("chunk")
    ap.add_argument("out")
    ap.add_argument("--gap", type=float, default=2.0)
    ap.add_argument("--minutes", type=float, default=55)
    a = ap.parse_args()
    q = deque()
    for line in open(a.chunk, encoding="utf-8"):
        line = line.rstrip("\n")
        if "\t" in line:
            s, p = line.split("\t", 1)
            q.append((s, p))
    total = len(q)
    deadline = time.time() + a.minutes * 60
    c = Client(a.gap)
    try:
        print("egress IP", requests.get("https://api.ipify.org", timeout=10).text, flush=True)
    except requests.RequestException:
        pass
    n = rows_total = splits = 0
    with gzip.open(a.out, "at", encoding="utf-8") as out:
        try:
            while q and time.time() < deadline:
                s, p = q[0]
                rows = search(c, p, s)
                q.popleft()
                big = rows is None or len(rows) >= SPLIT_AT
                st = "done"
                if big and len(p) < 12:
                    st = "split"
                    kids = [p + ch for ch in CHILD if not (p.endswith(" ") and ch == " ")]
                    q.extendleft((s, k) for k in reversed(kids))
                    splits += 1
                elif big:
                    st = "capped"
                out.write(json.dumps({"p": p, "s": s, "st": st, "rows": rows or []}) + "\n")
                n += 1
                rows_total += len(rows or [])
                if n % 50 == 0:
                    out.flush()
                    print(f"  {n} searches ({total} given, {splits} split, {len(q)} left), {rows_total:,} rows", flush=True)
        except TimeoutError as ex:
            print(str(ex), flush=True)
        for s, p in q:
            out.write(json.dumps({"p": p, "s": s, "st": "todo"}) + "\n")
    print(f"finished: {n} searches, {splits} split, {rows_total:,} rows, {len(q)} left for later", flush=True)


if __name__ == "__main__":
    main()
