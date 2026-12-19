
"""ECMWF IFS 0.25° medium-range control: 0–360h, selected pressure levels and all surface/soil fields."""
from __future__ import annotations

import argparse
import csv
import json
import math
import sqlite3
import tempfile
import shutil
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import eccodes as ec
import requests
from ecmwf.opendata import Client

ROOT = Path(__file__).resolve().parent
STEPS = list(range(0, 145, 3)) + list(range(150, 361, 6))
PRESSURE_LEVELS = (850, 700, 600)
PRESSURE_PARAMETERS = {"z", "t", "u", "v", "q", "w", "vo", "d", "gh", "r"}
JST = ZoneInfo("Asia/Tokyo")
SCHEMA = """
CREATE TABLE IF NOT EXISTS forecast (
    mountain TEXT NOT NULL,
    run_utc TEXT NOT NULL,
    valid_utc TEXT NOT NULL,
    forecast_hour INTEGER NOT NULL,
    field_no INTEGER NOT NULL,
    param_id INTEGER,
    parameter TEXT NOT NULL,
    parameter_name TEXT,
    level_type TEXT NOT NULL,
    level TEXT,
    step_type TEXT,
    start_step INTEGER,
    end_step INTEGER,
    units TEXT,
    value REAL,
    grid_lat REAL,
    grid_lon REAL,
    distance_km REAL,
    PRIMARY KEY(mountain,run_utc,forecast_hour,field_no)
);
CREATE INDEX IF NOT EXISTS ix_forecast ON forecast(run_utc,mountain,forecast_hour,parameter,level_type,level);
"""

def mountains():
    with (ROOT / "mountains.csv").open(encoding="utf-8-sig", newline="") as f:
        rows = list(csv.DictReader(f))
    for row in rows:
        row.update(lat=float(row["lat"]), lon=float(row["lon"]), elevation=float(row["elevation"]))
    if not rows or len({r["name"] for r in rows}) != len(rows):
        raise ValueError("mountains.csv needs unique, nonempty mountain names")
    return rows

def read_key(gid, key, default=None):
    try:
        return ec.codes_get(gid, key)
    except ec.CodesInternalError:
        return default

def utc_datetime(date, time):
    return datetime.strptime(f"{int(date):08d}{int(time):04d}", "%Y%m%d%H%M").replace(tzinfo=timezone.utc)

def extract(path, locations, step, run):
    result = []
    with Path(path).open("rb") as file:
        field_no = 0
        while (gid := ec.codes_grib_new_from_file(file)) is not None:
            field_no += 1
            try:
                grib_run = utc_datetime(ec.codes_get(gid, "dataDate"), ec.codes_get(gid, "dataTime"))
                valid = utc_datetime(ec.codes_get(gid, "validityDate"), ec.codes_get(gid, "validityTime"))
                if grib_run != run or valid != run + timedelta(hours=step):
                    raise RuntimeError(f"Unexpected GRIB time: {grib_run}, {valid}")
                param = str(read_key(gid, "shortName", "unknown"))
                level = read_key(gid, "level")
                if read_key(gid, "typeOfLevel") == "isobaricInhPa" and level not in PRESSURE_LEVELS:
                    continue
                meta = (read_key(gid, "paramId"), param,
                        read_key(gid, "name"), str(read_key(gid, "typeOfLevel", "unknown")),
                        str(level) if level is not None else None, read_key(gid, "stepType"),
                        read_key(gid, "startStep"), read_key(gid, "endStep"), read_key(gid, "units"))
                # Single read for all requested sites per GRIB message.
                points = ec.codes_grib_find_nearest_multiple(gid, False,
                    [m["lat"] for m in locations], [m["lon"] for m in locations])
                bitmap = read_key(gid, "bitmapPresent", 0)
                missing = read_key(gid, "missingValue") if bitmap else None
                for m, p in zip(locations, points, strict=True):
                    value = float(p.value)
                    if not math.isfinite(value) or (bitmap and value == missing):
                        value = None
                    result.append((m["name"], run.isoformat(), valid.isoformat(), step, field_no,
                                   *meta, value, p.lat, p.lon, p.distance))
            finally:
                ec.codes_release(gid)
    if not result:
        raise RuntimeError("GRIB contains no fields")
    expected = {(p, str(level)) for p in PRESSURE_PARAMETERS for level in PRESSURE_LEVELS}
    actual = {(r[6], r[9]) for r in result if r[8] == "isobaricInhPa"}
    if expected - actual:
        raise RuntimeError(f"Missing pressure fields: {sorted(expected - actual)}")
    if not any(r[8] != "isobaricInhPa" for r in result):
        raise RuntimeError("Missing surface/soil fields")
    return result

class IndexedTransferError(RuntimeError):
    """The public data endpoint returned an incomplete or incompatible response."""

TRANSFER_ERRORS = (
    requests.Timeout, requests.ConnectionError,
    requests.exceptions.ChunkedEncodingError, IndexedTransferError,
)

def switch_source_ok(exc):
    if isinstance(exc, TRANSFER_ERRORS):
        return True
    if isinstance(exc, requests.HTTPError):
        # Missing replica object or transient service error, not auth/throttling.
        return exc.response is not None and exc.response.status_code in {404, 408, 500, 502, 503, 504}
    return False

def range_get(url, start, end):
    """Fetch one contiguous indexed byte range, avoiding multi-part HTTP parsing."""
    for attempt in range(4):
        try:
            response = requests.get(url, headers={"Range": f"bytes={start}-{end}"},
                                    timeout=(20, 90))
            if response.status_code in (429, 500, 502, 503, 504):
                if attempt == 3:
                    response.raise_for_status()
                delay = min(120, max(5 * (2 ** attempt),
                            int(response.headers.get("Retry-After", "0"))
                            if response.headers.get("Retry-After", "").isdigit() else 0))
                time.sleep(delay)
                continue
            response.raise_for_status()
            if response.status_code != 206 or not response.headers.get("Content-Range", "").startswith(f"bytes {start}-{end}/"):
                raise IndexedTransferError(f"Unexpected response to indexed range {start}-{end}")
            if len(response.content) != end - start + 1:
                raise IndexedTransferError(f"Incomplete range {start}-{end}")
            return response.content
        except TRANSFER_ERRORS as exc:
            if attempt == 3:
                raise
            delay = 5 * (2 ** attempt)
            print(f"Range {start}-{end}: {type(exc).__name__}, retry in {delay}s", flush=True)
            time.sleep(delay)
    raise RuntimeError("Range download failed")

INDEXED_ORIGINS = ("ecmwf", "aws", "google")

def fetch_index(url, source, step):
    retry_statuses = {408, 429, 500, 502, 503, 504}
    for attempt in range(4):
        retry_after = ""
        try:
            response = requests.get(url, timeout=(20, 60))
            response.raise_for_status()
            entries = [json.loads(line) for line in response.text.splitlines() if line.strip()]
            if not entries:
                raise IndexedTransferError("Empty ECMWF index")
            return entries
        except requests.HTTPError as exc:
            if exc.response is None or exc.response.status_code not in retry_statuses or attempt == 3:
                raise
            reason = f"HTTP {exc.response.status_code}"
            retry_after = exc.response.headers.get("Retry-After", "")
        except (ValueError, *TRANSFER_ERRORS) as exc:
            if attempt == 3:
                if isinstance(exc, ValueError):
                    raise IndexedTransferError("Invalid ECMWF index") from exc
                raise
            reason = type(exc).__name__
        delay = max(5 * (2 ** attempt), int(retry_after) if retry_after.isdigit() else 0)
        if delay > 120:
            response.raise_for_status()
        print(f"{step:03d}h [{source}] index: {reason}; retry in {delay}s", flush=True)
        time.sleep(delay)

def fetch_indexed_step(client, run, step, path, source):
    """Read each origin's own index; offsets are never shared between origins."""
    day = run.strftime("%Y%m%d")
    hour = run.strftime("%H")
    base = (f"{client.url.rstrip('/')}/{day}/{hour}z/ifs/0p25/oper/"
            f"{day}{hour}0000-{step}h-oper-fc")
    entries = fetch_index(base + ".index", source, step)
    wanted = [e for e in entries if e["levtype"] != "pl" or
              int(e["levelist"]) in PRESSURE_LEVELS]
    if not wanted:
        raise IndexedTransferError("No fields found in ECMWF index")
    # Merge adjacent selected GRIB records into a single ordinary Range request.
    ranges = []
    for e in sorted(wanted, key=lambda x: x["_offset"]):
        start = int(e["_offset"])
        end = start + int(e["_length"]) - 1
        if ranges and start == ranges[-1][1] + 1:
            ranges[-1] = (ranges[-1][0], end)
        else:
            ranges.append((start, end))
    print(f"{step:03d}h [{source}]: {len(wanted)} indexed fields in {len(ranges)} ranges", flush=True)
    def get_range(interval):
        return range_get(base + ".grib2", *interval)
    # Only three concurrent requests; process one forecast time at a time.
    # Never hand a partial GRIB to the decoder or combine bytes across origins.
    partial = path.with_suffix(".part")
    try:
        with ThreadPoolExecutor(max_workers=3) as pool, partial.open("wb") as output:
            for chunk in pool.map(get_range, ranges):
                output.write(chunk)
        if partial.stat().st_size != sum(int(e["_length"]) for e in wanted):
            raise IndexedTransferError("Indexed download length mismatch")
        partial.replace(path)
    finally:
        partial.unlink(missing_ok=True)
    return path.stat().st_size

def fetch_step(client, run, step, path, source):
    if source in INDEXED_ORIGINS:
        return fetch_indexed_step(client, run, step, path, source)
    # Other ECMWF official mirrors still use the public client interface.
    common = dict(date=run.strftime("%Y%m%d"), time=run.hour,
                  stream="oper", type="fc", step=step)
    upper = path.with_name("pressure.grib2")
    surface = path.with_name("surface.grib2")
    client.retrieve(**common, levtype="pl",
                    levelist=list(PRESSURE_LEVELS), target=str(upper))
    client.retrieve(**common, levtype=["sfc", "sol"], target=str(surface))
    with path.open("wb") as output:
        for src in (upper, surface):
            with src.open("rb") as f:
                shutil.copyfileobj(f, output)
            src.unlink()
    return path.stat().st_size

def save_step(db, rows, run, step):
    with db:
        db.execute("DELETE FROM forecast WHERE run_utc=? AND forecast_hour=?", (run.isoformat(), step))
        db.executemany("INSERT INTO forecast VALUES (" + ",".join("?" for _ in range(18)) + ")", rows)

def render(db, locations, run, out, preview):
    # Save compact data for every field; one numeric row at a time is rendered in JS.
    raw = {}
    for m in locations:
        fields = []
        seen = {}
        values = {}
        coords = None
        for row in db.execute("""SELECT forecast_hour,parameter,parameter_name,level_type,level,step_type,
                  units,start_step,end_step,value,grid_lat,grid_lon,distance_km,param_id
                  FROM forecast WHERE run_utc=? AND mountain=? ORDER BY forecast_hour,field_no""",
                  (run.isoformat(),m["name"])):
            hour, param, name, lt, level, st, unit, start, end, val, lat,lon,dist,pid = row
            key = (param, lt, level, st, unit, pid)
            if key not in seen:
                seen[key] = len(fields)
                fields.append([param,name,lt,level,st,unit,pid])
            values.setdefault(hour,{})[seen[key]] = [val,start,end]
            if coords is None:
                coords=[lat,lon,dist]
        frames=[]
        for hour, data in values.items():
            frames.append([hour,(run+timedelta(hours=hour)).astimezone(JST).isoformat(),data])
        raw[m["name"]] = {"elevation":m["elevation"],"lat":m["lat"],"lon":m["lon"],
                         "grid":coords,"fields":fields,"frames":frames}
    payload = {"run":run.astimezone(JST).isoformat(),"run_utc":run.isoformat(),
               "generated":datetime.now(JST).isoformat(),"preview":preview,"mountains":raw}
    src=(ROOT/"template.html").read_text(encoding="utf-8")
    # Prevent JSON from ending its script element if custom mountain names contain markup.
    packed=json.dumps(payload,ensure_ascii=False,separators=(",",":"),allow_nan=False).replace("<","\\u003c")
    out.parent.mkdir(parents=True,exist_ok=True)
    tmp=out.with_suffix(".tmp")
    tmp.write_text(src.replace("__FORECAST_PAYLOAD__",packed),encoding="utf-8")
    tmp.replace(out)

def make_client(source):
    return Client(source=source, model="ifs", resol="0p25",
                  maximum_retries=3, retry_after=30)

def select_run(source):
    candidates = INDEXED_ORIGINS if source == "ecmwf" else (source,)
    for i, candidate in enumerate(candidates):
        client = make_client(candidate)
        try:
            run = client.latest(stream="oper", type="fc", step=360)
            return run.replace(tzinfo=timezone.utc), client, candidate
        except (requests.RequestException, IndexedTransferError) as exc:
            if i+1 == len(candidates) or not switch_source_ok(exc):
                raise
            print(f"{candidate} catalogue unavailable ({exc}); checking {candidates[i+1]}", flush=True)

def fetch_with_mirror(client, run, step, path, active_source, fallback_enabled):
    candidates = (
        INDEXED_ORIGINS[INDEXED_ORIGINS.index(active_source):]
        if fallback_enabled and active_source in INDEXED_ORIGINS else (active_source,)
    )
    for i, source in enumerate(candidates):
        if i:
            client = make_client(source)
        try:
            size = fetch_step(client, run, step, path, source)
            return size, client, source
        except (requests.RequestException, IndexedTransferError) as exc:
            if i+1 == len(candidates) or not switch_source_ok(exc):
                raise
            print(
                f"{step:03d}h [{source}] failed ({exc}); trying official mirror {candidates[i+1]}, "
                f"same forecast initialization {run.isoformat()}",
                flush=True,
            )

def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--test",action="store_true",help="download one forecast time only, don't publish the output")
    parser.add_argument("--local-grib",type=Path,help="decode an existing 24h GRIB file as a preview")
    parser.add_argument("--source",default="ecmwf",choices=["ecmwf","aws","azure","google"])
    parser.add_argument("--db",type=Path,default=ROOT/"weather.db")
    parser.add_argument("--output",type=Path,default=ROOT/"public"/"index.html")
    args=parser.parse_args()
    locations=mountains()
    preview=args.test or bool(args.local_grib)
    steps=[24] if preview else STEPS
    if args.local_grib:
        with args.local_grib.open("rb") as f:
            gid=ec.codes_grib_new_from_file(f)
            if gid is None:
                raise RuntimeError("No GRIB messages")
            try:
                run=utc_datetime(ec.codes_get(gid,"dataDate"),ec.codes_get(gid,"dataTime"))
            finally:
                ec.codes_release(gid)
    else:
        run, client, active_source = select_run(args.source)
    print("Forecast initialization UTC:",run,flush=True)
    # Keep preview files distinct from production.
    dbpath=args.db if not preview else args.db.with_name("preview.db")
    out=args.output if not preview else args.output.with_name("preview.html")
    dbpath.parent.mkdir(parents=True,exist_ok=True)
    with sqlite3.connect(dbpath) as db:
        db.executescript(SCHEMA)
        with tempfile.TemporaryDirectory() as td:
            path=Path(td)/"forecast.grib2"
            for step in steps:
                if args.local_grib:
                    rows=extract(args.local_grib,locations,step,run)
                else:
                    start = time.monotonic()
                    downloaded, client, active_source = fetch_with_mirror(
                        client, run, step, path, active_source, fallback_enabled=(args.source == "ecmwf")
                    )
                    download_seconds = time.monotonic() - start
                    rows=extract(path,locations,step,run)
                    extract_seconds = time.monotonic() - start - download_seconds
                    print(f"{step:03d}h: {downloaded / 1e6:.1f} MB, "
                          f"download {download_seconds:.1f}s, extract {extract_seconds:.1f}s", flush=True)
                save_step(db, rows, run, step)
                if path.exists():
                    path.unlink()
                print(f"{step:03d}h: {len(rows):,} records",flush=True)
        # Publish only after ALL requested steps have been saved successfully.
        render(db,locations,run,out,preview)
    print("HTML:",out,"bytes:",out.stat().st_size,flush=True)

if __name__=="__main__":
    main()
