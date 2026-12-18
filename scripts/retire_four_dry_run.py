"""Read-only, offline inventory. No apply mode, deletion, service imports or network."""
import argparse
import datetime
import hashlib
import json
import math
import os
from pathlib import Path
import re
import stat
import sys
import tarfile

MARKETS = {
    "gold": ("PAXG-USD", "XAUUSDT", "binance-futures-xau-liquidation-cohorts-v2.1"),
    "silver": ("XAG-USD", "XAGUSDT", "binance-futures-xag-liquidation-cohorts-v2.1"),
    "imx": ("IMX-USD", "IMXUSDT", "binance-spot-imx-liquidation-cohorts-v2.1"),
    "sol": ("SOL-USD", "SOLUSDT", "binance-spot-sol-liquidation-cohorts-v2.1"),
}
DOM = {market.lower(): market for market, _, _ in MARKETS.values()}
SYMBOLS = {symbol for _, symbol, _ in MARKETS.values()}
ARCHIVE = "dom-archive-paxg-xag-imx-sol-20261214.tar.gz"
SHARED = "binance-hourly-closes.json"
REFERENCE = {"directoryFiles": 113, "sidecars": 7, "openInterest": 4,
             "archives": 1, "dedicatedBytes": 176430495}
JOURNALS = ("gap-observations", "liquidity-observations/source-candles",
            "liquidity-observations/intrusions")
# Possible names in the parent revision. Neither existence nor ownership is assumed.
SIDECARS = {}
for key, (market, symbol, _) in MARKETS.items():
    suffix = "intrusion" if key in ("gold", "silver") else "trade"
    state = f"open-liquidity-v2-{key}-{suffix}-state.json"
    SIDECARS[state] = SIDECARS[f"{key}-manual-trade-override.json"] = market
    if key in ("imx", "sol"):
        for name in (state + ".entry-lease.json", state + ".zone.json",
                     f"coinglass-whale-history-{key}.json", f"{key}-intrusion-futures-delta.json",
                     f"{symbol.lower()}-intrusion-spot-poc.json"):
            SIDECARS[name] = market


class Blocked(Exception):
    pass


def check(ok, reason):
    if not ok:
        raise Blocked(reason)


def unique(pairs):
    result = {}
    for key, value in pairs:
        check(key not in result, "duplicate JSON key")
        result[key] = value
    return result


def decode(raw):
    return json.loads(raw.decode("utf-8"), object_pairs_hook=unique,
                      parse_constant=lambda _: check(False, "invalid JSON number"))


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def stamp(info):
    return (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns, info.st_nlink)


def inspect(path, directory, device=None):
    info = path.lstat()
    check(not stat.S_ISLNK(info.st_mode) and not getattr(info, "st_file_attributes", 0) & 1024,
          "symlink or reparse point")
    check(device is None or info.st_dev == device, "nested volume")
    check(stat.S_ISDIR(info.st_mode) if directory else stat.S_ISREG(info.st_mode) and info.st_nlink == 1,
          "not a directory or not an exclusive regular file")
    return info


def hourly(raw):
    rows = decode(raw)
    check(isinstance(rows, list) and rows, "unexpected hourly root")
    seen, targets, keep = set(), [], []
    for row in rows:
        check(isinstance(row, dict) and set(row) == {"symbol", "openTime", "closeTime", "close"},
              "unexpected hourly keys")
        symbol, opened, close = row["symbol"], row["openTime"], row["close"]
        check(isinstance(symbol, str) and re.fullmatch("[A-Z0-9]+USDT", symbol) and symbol not in seen,
              "unknown or duplicate hourly symbol")
        seen.add(symbol)
        check(type(opened) is int and opened > 0 and opened % 3600000 == 0 and
              type(row["closeTime"]) is int and row["closeTime"] == opened + 3599999 and
              isinstance(close, str) and re.fullmatch(r"[0-9]+(?:\.[0-9]+)?", close) and
              math.isfinite(float(close)) and float(close) > 0, "invalid hourly candle")
        if symbol in SYMBOLS:
            targets.append(symbol)
        else:
            keep.append(row)
    check(keep, "no retained hourly records")
    return {"targetSymbols": sorted(targets), "retainedCount": len(keep),
            "retainedSha256": sha(json.dumps(keep, sort_keys=True).encode())}


def dom_file(name):
    match = re.fullmatch(r"dom-([0-9]{4}-[0-9]{2}-[0-9]{2})\.ndjson", name)
    check(match, "unexpected DOM file")
    datetime.date.fromisoformat(match[1])


def archive_index(stream):
    # No extraction. Even a matching index does not prove exclusive payload ownership.
    seen, markets = set(), set()
    total = 0
    with tarfile.open(fileobj=stream, mode="r|gz") as archive:
        for member in archive:
            parts = member.name.split("/")
            if parts[0] == "decentralized-dom":
                parts = parts[1:]
            check(len(seen) < 4096 and 1 <= len(parts) <= 2 and parts[0] in DOM and
                  tuple(parts) not in seen, "unsafe, duplicate or unrelated archive member")
            seen.add(tuple(parts))
            if len(parts) == 1:
                check(member.isdir(), "invalid archive folder")
            else:
                check(member.isfile() and not member.issparse(), "nonregular archive member")
                dom_file(parts[1])
                markets.add(parts[0])
            total += member.size
            check(0 <= member.size and total <= 1024**3, "archive limit")
    check(markets == set(DOM), "archive lacks expected markets")
    return len(seen)


def scan(root):
    check(root.is_absolute() and ".." not in root.parts and root.parent != root, "unsafe root")
    for parent in reversed(root.parents):
        inspect(parent, True)
    device = inspect(root, True).st_dev
    records, observed, inodes, problems = [], {}, set(), []
    counts = dict.fromkeys(REFERENCE, 0)
    shared = {}

    def folder(path):
        observed[path] = stamp(inspect(path, True, device))
        return sorted(path.iterdir(), key=lambda p: p.name)

    def visit(path, category, market, group=None, model=None):
        info = inspect(path, False, device)
        check((device, info.st_ino) not in inodes, "duplicate file identity")
        inodes.add((device, info.st_ino))
        observed[path] = stamp(info)
        check(0 < info.st_size <= 512 * 1024**2, "empty or oversized file")
        item = {"path": path.relative_to(root).as_posix(), "market": market,
                "bytes": info.st_size, "category": category}
        flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_BINARY", 0)
        with os.fdopen(os.open(path, flags), "rb") as stream:
            check(stamp(os.fstat(stream.fileno())) == stamp(info), "file changed before open")
            digest = hashlib.sha256()
            for chunk in iter(lambda: stream.read(256 * 1024), b""):
                digest.update(chunk)
            item["sha256"] = digest.hexdigest()
            stream.seek(0)
            if category == "shared-keep":
                check(info.st_size <= 1024**2, "hourly size")
                shared.update(hourly(stream.read()))
            elif category == "archive-hold":
                item["members"] = archive_index(stream)
            elif category in ("open-interest-review", "replica-review"):
                check(info.st_size <= 24 * 1024**2, "cache too large for bounded validation")
                data = decode(stream.read())
                if category == "open-interest-review":
                    check(isinstance(data, dict) and data.get("version") == 1 and
                          data.get("symbol") == model and isinstance(data.get("records"), list),
                          "open interest schema or symbol mismatch")
                else:
                    check(isinstance(data, list) and data and all(isinstance(row, dict) and
                          row.get("modelVersion") == model for row in data), "wrong replica model")
            elif category == "dom-review":
                while line := stream.readline(1024**2):
                    check(len(line) < 1024**2 and decode(line).get("market") == market, "DOM market mismatch")
            check(stamp(os.fstat(stream.fileno())) == stamp(info), "changed during scan")
        if group:
            counts[group] += 1
            counts["dedicatedBytes"] += info.st_size
        records.append(item)

    def replica(path, market, model, prefix=""):
        for child in folder(path):
            label = prefix + child.name
            if label in (*JOURNALS, "liquidity-observations"):
                replica(child, market, model, label + "/")
            elif label == model + ".json":
                visit(child, "replica-review", market, "directoryFiles", model)
            elif prefix.rstrip("/") in JOURNALS and re.fullmatch(
                    re.escape(model) + r"-[0-9]{4}-(0[1-9]|1[0-2])\.jsonl", child.name):
                visit(child, "audit-keep", market, "directoryFiles")
            else:
                raise Blocked("unexpected object inside dedicated replica directory")

    def sidecars():
        return sorted({path.name for path in root.iterdir()}.intersection(SIDECARS))

    names = sidecars()
    dom = root / "decentralized-dom"
    interest = root / "binance-open-interest"
    inspect(dom, True, device)
    inspect(interest, True, device)
    for key, (market, symbol, model) in MARKETS.items():
        replica(root / ("open-liquidity-v2-" + key), market, model)
        for file in folder(dom / market.lower()):
            dom_file(file.name)
            visit(file, "dom-review", market, "directoryFiles")
        visit(interest / (symbol.lower() + ".json"), "open-interest-review", market, "openInterest", symbol)
    for name in names:
        visit(root / name, "state-hold", SIDECARS[name], "sidecars")
    visit(root / ARCHIVE, "archive-hold", "four", "archives")
    visit(root / SHARED, "shared-keep", "shared")
    check(names == sidecars(), "sidecar list changed during inventory")
    inspect(dom, True, device)
    inspect(interest, True, device)
    for path, before in observed.items():
        check(stamp(path.lstat()) == before, "path changed during inventory")
    for field, expected in REFERENCE.items():
        if counts[field] != expected:
            problems.append(f"{field}: expected {expected}, found {counts[field]}")
    manifest = {"schema": 1, "root": str(root), "counts": counts, "hourly": shared, "files": records}
    return {**manifest, "problems": problems, "manifestSha256": sha(json.dumps(manifest, sort_keys=True).encode())}


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--root", required=True, type=Path, action="append")
    parser.add_argument("--expect-sha256", action="append")
    args = parser.parse_args()
    try:
        check(len(args.root) == 1 and len(args.expect_sha256 or []) <= 1, "duplicate argument")
        report = scan(args.root[0])
        if args.expect_sha256 and args.expect_sha256[0] != report["manifestSha256"]:
            report["problems"].append("different from reviewed manifest")
        report["status"] = "BLOCKED" if report["problems"] else "REVIEW_ONLY"
        print(json.dumps(report, indent=2))
        return 2 if report["problems"] else 0
    except (Blocked, OSError, ValueError, TypeError, AttributeError, RecursionError, tarfile.TarError, EOFError) as error:
        print(json.dumps({"status": "BLOCKED", "reason": str(error) if isinstance(error, Blocked)
                          else type(error).__name__, "path": getattr(error, "filename", None)}))
        return 2


if __name__ == "__main__":
    sys.exit(main())
