"""Synthetic disks only; exercise the same CLI used for the operator's read-only check."""
import datetime
import hashlib
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile
import unittest

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "retire_four_dry_run.py"
sys.path.insert(0, str(SCRIPT.parent))
import retire_four_dry_run as dry


def save(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data), encoding="utf-8")


def pack(root, extra=None):
    with tarfile.open(root / dry.ARCHIVE, "w:gz") as archive:
        for folder in dry.DOM:
            member = tarfile.TarInfo(f"{folder}/dom-2026-12-01.ndjson")
            member.size = 2
            archive.addfile(member, io.BytesIO(b"{}"))
        if extra:
            archive.addfile(extra)


def candle(symbol):
    return {"symbol": symbol, "openTime": 3600000, "closeTime": 7199999, "close": "1.25"}


def fixture(root):
    day = datetime.date(2026, 11, 1)
    for i, (slug, (market, symbol, model)) in enumerate(dry.MARKETS.items()):
        folder = root / ("open-liquidity-v2-" + slug)
        save(folder / (model + ".json"), [{"modelVersion": model}])
        save(folder / "gap-observations" / (model + "-2026-12.jsonl"), {"market": market})
        for d in range(27 if i == 0 else 26):
            name = f"dom-{day + datetime.timedelta(days=d)}.ndjson"
            save(root / "decentralized-dom" / market.lower() / name, {"market": market})
        save(root / "binance-open-interest" / (symbol.lower() + ".json"),
             {"version": 1, "symbol": symbol, "records": []})
    for name in list(dry.SIDECARS)[:7]:
        save(root / name, {})
    pack(root)
    target = root / dry.SHARED
    save(target, [candle(s) for s in ["WLDUSDT", "BTCUSDT", "SOLVUSDT", "PAXGUSDT", *sorted(dry.SYMBOLS)]])
    save(root / "dydx-v4-managed-orders.json", {"WLD-USD": "synthetic"})
    save(root / "binance-open-interest" / "solvusdt.json", {})
    save(root / "open-liquidity-v2-wld" / "wld.json", {})
    save(root / "dom-archive-other.tar.gz", {})
    save(root / "open-liquidity-v2-sol-trade-state.json.bak", {})
    save(root / "executed-alerts.json", {})


def fingerprints(root):
    def hash_file(path):
        digest = hashlib.sha256()
        with path.open("rb") as stream:
            for chunk in iter(lambda: stream.read(262144), b""):
                digest.update(chunk)
        return digest.hexdigest()
    return {p.relative_to(root): (p.stat().st_mtime_ns, hash_file(p)) for p in root.rglob("*") if p.is_file()}


class Retirement(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        fixture(self.root)

    def cli(self, *args, status=2):
        result = subprocess.run([sys.executable, "-B", str(SCRIPT), "--root", str(self.root), *args],
                                capture_output=True, text=True, timeout=30)
        self.assertEqual(result.returncode, status, result.stderr)
        return json.loads(result.stdout)

    def test_exact_inventory_idempotence_and_digest(self):
        # Sparse padding in a synthetic held file exercises the real byte gate with no CLI override.
        initial = self.cli()
        self.assertEqual(len(initial["problems"]), 1)
        pad = self.root / next(iter(dry.SIDECARS))
        with pad.open("ab") as stream:
            stream.truncate(pad.stat().st_size + 176430495 - initial["counts"]["dedicatedBytes"])
        before = fingerprints(self.root)
        report = self.cli(status=0)
        self.assertEqual(report["counts"], {"directoryFiles": 113, "sidecars": 7, "openInterest": 4,
                                           "archives": 1, "dedicatedBytes": 176430495})
        self.assertEqual(report["status"], "REVIEW_ONLY")
        files = report["files"]
        self.assertEqual(len({f["path"] for f in files}), 126)
        self.assertEqual(sum(f["category"] == "audit-keep" for f in files), 4)
        self.assertEqual(report["hourly"]["targetSymbols"], ["IMXUSDT", "SOLUSDT", "XAGUSDT", "XAUUSDT"])
        self.assertEqual(report["hourly"]["retainedCount"], 4)
        for file in files:
            self.assertNotRegex(file["path"], r"wld|dydx|other|\.bak|solv|executed-alerts")
        pin = ["--expect-sha256", report["manifestSha256"]]
        self.assertEqual(self.cli(*pin, status=0), report)
        self.assertEqual(fingerprints(self.root), before)
        save(self.root / list(dry.SIDECARS)[1], [])
        self.assertIn("different from reviewed manifest", self.cli(*pin)["problems"])

    def test_partial_or_missing_inventory(self):
        old = self.root / next(iter(dry.SIDECARS))
        old.rename(self.root / "not-allowed.json")
        self.assertEqual(self.cli()["counts"]["sidecars"], 6)
        (self.root / "open-liquidity-v2-sol").rename(self.root / "elsewhere")
        self.assertEqual(self.cli()["status"], "BLOCKED")

    def test_schema_duplicates_and_missing_hourly(self):
        hourly = self.root / dry.SHARED
        for rows in [{}, [candle("SOLUSDT")] * 2, [{**candle("BTCUSDT"), "extra": 1}],
                     [candle("solusdt")], [{**candle("IMXUSDT"), "closeTime": 1}]]:
            save(hourly, rows)
            self.assertEqual(self.cli()["status"], "BLOCKED")
        hourly.write_text('[{"symbol":"SOLUSDT","symbol":"BTCUSDT"}]', encoding="utf-8")
        self.assertEqual(self.cli()["reason"], "duplicate JSON key")
        hourly.rename(self.root / "missing.json")
        self.assertEqual(self.cli()["status"], "BLOCKED")

    def test_foreign_content_and_unknown_path(self):
        interest = self.root / "binance-open-interest" / "solusdt.json"
        save(interest, {"version": 1, "symbol": "WLDUSDT", "records": []})
        self.assertIn("symbol mismatch", self.cli()["reason"])
        save(interest, {"version": 1, "symbol": "SOLUSDT", "records": []})
        save(self.root / "decentralized-dom/sol-usd/dom-2026-11-01.ndjson", {"market": "SOLV-USD"})
        self.assertIn("DOM market", self.cli()["reason"])
        save(self.root / "open-liquidity-v2-gold/backup.json", {})
        self.assertIn("unexpected object", self.cli()["reason"])

    def test_unsafe_archive(self):
        for name in ["../other", "/abs", "wld-usd/dom-2026-12-02.ndjson", "sol-usd/dom-2026-12-01.ndjson"]:
            pack(self.root, tarfile.TarInfo(name))
            self.assertIn("archive", self.cli()["reason"])
        link = tarfile.TarInfo("sol-usd/dom-2026-12-02.ndjson")
        link.type = tarfile.SYMTYPE
        link.linkname = "../dydx-v4-managed-orders.json"
        pack(self.root, link)
        self.assertIn("nonregular", self.cli()["reason"])

    def test_hardlink_and_traversal(self):
        os.link(self.root / dry.ARCHIVE, self.root / "another-name")
        self.assertIn("exclusive regular", self.cli()["reason"])
        self.assertIn("duplicate argument", self.cli("--root", str(self.root))["reason"])
        with self.assertRaisesRegex(dry.Blocked, "unsafe root"):
            dry.scan(self.root / "a/..")

    def test_symlink(self):
        folder = self.root / "open-liquidity-v2-imx"
        moved = self.root / "other"
        folder.rename(moved)
        try:
            folder.symlink_to(moved, target_is_directory=True)
        except OSError:
            if os.name != "nt":
                raise
            subprocess.run(["powershell", "-NoProfile", "-Command",
                            "New-Item -ItemType Junction -Path open-liquidity-v2-imx -Target other"],
                           cwd=self.root, capture_output=True, check=True)
        self.assertIn("reparse" if os.name == "nt" else "symlink", self.cli()["reason"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
