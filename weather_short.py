"""Refresh the overlap with the 06/18 UTC IFS run without replacing the long tail."""
from __future__ import annotations

import argparse
import json
import math
import re
import sqlite3
import tempfile
import time
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

import weather as wx

STEPS = tuple(range(0, 145, 3))
PAGE_URL = "https://mthijiri3013.github.io/Mountain-forecast/index.html"
PAYLOAD = re.compile(r'<script id="forecastData" type="application/json">([\s\S]*?)</script>')
PRECIP = ("tp", "sf")


def read_payload(html):
    match = PAYLOAD.search(html)
    if not match:
        raise ValueError("Missing forecastData in HTML")
    data = json.loads(match[1])
    if data.get("preview") is not False or not data.get("mountains"):
        raise ValueError("Expected a complete production forecast")
    return data


def read_time(s):
    result = datetime.fromisoformat(s)
    if result.utcoffset() is None:
        raise ValueError("Timestamp has no timezone")
    return result.astimezone(timezone.utc)


def check_frames(mountain, steps, run):
    frames = mountain["frames"]
    if [f[0] for f in frames] != list(steps) or any(
        read_time(f[1]) != run + timedelta(hours=f[0]) or not f[2] for f in frames
    ):
        raise ValueError("Unexpected or incomplete forecast timeline")


def field_key(field):
    # The field label can change; short name, level, step type, unit and id must match.
    return tuple(field[:1] + field[2:])


def precip_index(mountain, parameter):
    return next((str(i) for i, f in enumerate(mountain["fields"])
                 if f[0] == parameter and f[2] == "surface"), None)


def intervals(mountain, parameter):
    """Convert native cumulative values to interval millimetres within one run."""
    key = precip_index(mountain, parameter)
    result = {}
    for prev, cur in zip(mountain["frames"], mountain["frames"][1:]):
        a, b = prev[0], cur[0]
        value = None
        x = cur[2].get(key)
        y = prev[2].get(key)
        if x is not None and x[0] is not None and x[2] == b:
            if x[1] == a:
                value = x[0] * 1000
            elif y is not None and y[0] is not None and y[2] == a and x[1] == y[1]:
                value = max(0, x[0] - y[0]) * 1000
        result[b] = value
    return result


def combine(long, short):
    base_run, short_run = read_time(long["run_utc"]), read_time(short["run_utc"])
    if long.get("short_run") or base_run.hour not in (0, 12) or short_run - base_run != timedelta(hours=6):
        raise ValueError("Expected an unmodified 00/12 UTC run plus its next 06/18 UTC run")
    if long["mountains"].keys() != short["mountains"].keys():
        raise ValueError("Mountain list differs; run the full update before the short update")

    out = deepcopy(long)
    # Keep run/run_utc as the reference for the unchanged 85-frame timeline.
    out["short_run"] = short_run.astimezone(wx.JST).isoformat()
    out["generated"] = datetime.now(wx.JST).isoformat()
    out["short_first_valid"] = (short_run + timedelta(hours=3)).astimezone(wx.JST).isoformat()
    out["short_last_valid"] = (short_run + timedelta(hours=144)).astimezone(wx.JST).isoformat()
    for name, base in long["mountains"].items():
        fresh, merged = short["mountains"][name], out["mountains"][name]
        check_frames(base, wx.STEPS, base_run)
        check_frames(fresh, STEPS, short_run)
        if any(not math.isclose(base[k], fresh[k], abs_tol=1e-7) for k in ("lat", "lon", "elevation")) or any(
            not math.isclose(a, b, abs_tol=1e-7) for a, b in zip(base["grid"][:2], fresh["grid"][:2], strict=True)
        ):
            raise ValueError(f"Coordinates changed for {name}; run the full update first.")

        keys = {field_key(f): i for i, f in enumerate(merged["fields"])}
        indices = {}
        for i, field in enumerate(fresh["fields"]):
            key = field_key(field)
            if key not in keys:
                keys[key] = len(merged["fields"])
                merged["fields"].append(deepcopy(field))
            indices[str(i)] = str(keys[key])
        for param in PRECIP:
            a, b = precip_index(base, param), precip_index(fresh, param)
            if a is None or b is None or field_key(base["fields"][int(a)]) != field_key(fresh["fields"][int(b)]):
                raise ValueError(f"Incompatible {param} fields for {name}")

        old_rain = {p: intervals(base, p) for p in PRECIP}
        new_rain = {p: intervals(fresh, p) for p in PRECIP}
        merged["interval_mm"] = {}
        new_frames = {f[0]: f for f in fresh["frames"]}
        for i, frame in enumerate(merged["frames"]):
            hour = frame[0]
            fresh_hour = hour - 6
            left = merged["frames"][i - 1][0] - 6 if i else None
            replace = fresh_hour in new_frames and left is not None and left >= 0
            amounts = {p: old_rain[p].get(hour) for p in PRECIP}
            if replace:
                frame[2] = {indices[k]: deepcopy(v) for k, v in new_frames[fresh_hour][2].items()}
                for p in PRECIP:
                    amounts_in_window = [new_rain[p].get(h) for h in range(left + 3, fresh_hour + 1, 3)]
                    amounts[p] = sum(amounts_in_window) if all(x is not None for x in amounts_in_window) else None
            merged["interval_mm"][str(hour)] = amounts
    return out


def fetch_baseline():
    retry = Retry(total=2, backoff_factor=1, status_forcelist=[500, 502, 503, 504],
                  allowed_methods={"GET"})
    with requests.Session() as session:
        session.mount("https://", HTTPAdapter(max_retries=retry))
        result = session.get(PAGE_URL, params={"short-update": int(time.time())}, timeout=(10, 60))
        result.raise_for_status()
        return read_payload(result.text if result.encoding == "utf-8" else result.content.decode("utf-8"))


def write_html(payload, output):
    src = (wx.ROOT / "template.html").read_text(encoding="utf-8")
    marker = "__FORECAST_PAYLOAD__"
    if src.count(marker) != 1:
        raise ValueError("Expected one template payload marker")
    packed = json.dumps(payload, ensure_ascii=False, separators=(",", ":"), allow_nan=False).replace("<", "\\u003c")
    output.parent.mkdir(parents=True, exist_ok=True)
    temp = output.with_suffix(".tmp")
    temp.write_text(src.replace(marker, packed), encoding="utf-8")
    temp.replace(output)


def download_short(run, locations, hold, db_path):
    path = hold / "short.grib2"
    client, source = wx.make_client("ecmwf"), "ecmwf"
    # Check the terminal step first (and find a working mirror before all other downloads).
    with sqlite3.connect(db_path) as db:
        db.executescript(wx.SCHEMA)
        for step in (STEPS[-1], *STEPS[:-1]):
            start = time.monotonic()
            size, client, source = wx.fetch_with_mirror(client, run, step, path, source, True)
            rows = wx.extract(path, locations, step, run)
            if not rows or {r[0] for r in rows} != {m["name"] for m in locations}:
                raise ValueError(f"Incomplete short-run extraction at step {step}")
            wx.save_step(db, rows, run, step)
            path.unlink()
            print(f"{step:03}h [{source}]: {len(rows)} records, {size / 1e6:.1f} MB, "
                  f"{time.monotonic() - start:.1f}s", flush=True)
        temp = hold / "short.html"
        wx.render(db, locations, run, temp, preview=False)
        return read_payload(temp.read_text(encoding="utf-8"))


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--base-html", type=Path, help="Use a saved full forecast instead of fetching Pages")
    p.add_argument("--short-html", type=Path, help="Use a saved short-run forecast without contacting ECMWF")
    p.add_argument("--output", type=Path, default=wx.ROOT / "public/index.html")
    p.add_argument("--db", type=Path, default=wx.ROOT / "weather-short.db")
    args = p.parse_args()
    long = (read_payload(args.base_html.read_text(encoding="utf-8"))
            if args.base_html else fetch_baseline())
    run = read_time(long["run_utc"]) + timedelta(hours=6)
    if long.get("short_run"):
        raise ValueError("This full forecast already received a short update; nothing to publish")
    if run.hour not in (6, 18):
        raise ValueError("Baseline is not a 00/12 UTC long run")
    print(f"Long run UTC: {long['run_utc']}; target short run UTC: {run.isoformat()}", flush=True)
    if args.short_html:
        short = read_payload(args.short_html.read_text(encoding="utf-8"))
    else:
        age = datetime.now(timezone.utc) - run
        if not timedelta(hours=3, minutes=30) <= age < timedelta(hours=12):
            raise ValueError("This baseline does not match a current short-run publication window")
        with tempfile.TemporaryDirectory() as tmp:
            short = download_short(run, wx.mountains(), Path(tmp), args.db)
    merged = combine(long, short)
    write_html(merged, args.output)
    print(f"HTML: {args.output} ({len(wx.STEPS)} frames per mountain)", flush=True)


if __name__ == "__main__":
    main()
