"""Fetch Minnesota SOS business detail pages for one shard of filing GUIDs and save the raw HTML.

Usage: python fetch_details.py chunks/<batch>/<shard>.txt out.jsonl.gz [--gap 2] [--minutes 340]
One page every --gap seconds from this machine's IP. Blocks (403/429/503, resets, timeouts) back off up to 5 min;
after 30 min blocked, or when --minutes runs out, it stops and keeps what it has. Output: one JSON line per page,
{"g": guid, "s": http status, "h": html}. Parsing happens later, when results are merged.
"""
import argparse
import gzip
import json
import time

import requests

DETAIL = "https://mblsportal.sos.mn.gov/Business/SearchDetails?filingGuid={g}"
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("chunk")
    ap.add_argument("out")
    ap.add_argument("--gap", type=float, default=2.0)
    ap.add_argument("--minutes", type=float, default=340)
    a = ap.parse_args()
    guids = [l.strip() for l in open(a.chunk) if l.strip()]
    deadline = time.time() + a.minutes * 60
    s = requests.Session()
    s.headers["User-Agent"] = UA
    try:
        print("egress IP", requests.get("https://api.ipify.org", timeout=10).text, flush=True)
    except requests.RequestException:
        pass
    done = bad = 0
    last = 0.0
    blocked_since = None
    backoff = 5
    with gzip.open(a.out, "at", encoding="utf-8") as out:
        i = 0
        while i < len(guids):
            if time.time() > deadline:
                print("time budget used; stopping", flush=True)
                break
            time.sleep(max(0.0, a.gap - (time.time() - last)))
            last = time.time()
            g = guids[i]
            try:
                r = s.get(DETAIL.format(g=g), timeout=(8, 60))
                ok = r.status_code == 200 and "navbar-brand" in r.text
                block = r.status_code in (403, 429, 503) or (r.status_code == 200 and len(r.text) < 500)
            except requests.RequestException as ex:
                r, ok, block = None, False, True
                print(f"  {g} {type(ex).__name__}", flush=True)
            if block:
                blocked_since = blocked_since or time.time()
                if time.time() - blocked_since > 1800:
                    print("blocked 30 min; stopping", flush=True)
                    break
                print(f"  blocked ({r.status_code if r is not None else 'conn'}); waiting {backoff}s", flush=True)
                time.sleep(backoff)
                backoff = min(backoff * 2, 300)
                s = requests.Session()
                s.headers["User-Agent"] = UA
                continue                      # same guid again
            blocked_since, backoff = None, 5
            out.write(json.dumps({"g": g, "s": r.status_code, "h": r.text}) + "\n")
            done += 1
            bad += not ok
            i += 1
            if done % 100 == 0:
                out.flush()
                print(f"  {done}/{len(guids)} saved ({bad} without the record header)", flush=True)
    print(f"finished: {done}/{len(guids)} saved, {bad} without the record header", flush=True)


if __name__ == "__main__":
    main()
