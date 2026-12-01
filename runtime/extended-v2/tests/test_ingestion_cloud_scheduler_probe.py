"""Offline contract tests for the read-only HF cloud inventory pilot."""
import hashlib
import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

from src.ingestion.cloud_scheduler_probe import inventory, main


class CloudInventoryTests(unittest.TestCase):
    def setUp(self):
        self.bucket = "CourseworkBigData/env-event-lake"
        self.prefix = "lake/v1"
        self.raw = "data/raw/era5/a.grib"
        self.manifest = "data/raw/era5/manifests/a.manifest.json"
        self.payload = b"GRIB test data"
        self.doc = {
            "file": self.raw, "bytes": len(self.payload),
            "sha256": hashlib.sha256(self.payload).hexdigest(),
            "status": "success",
        }
        self.mf_bytes = json.dumps(self.doc).encode()
        self.nodes = [
            SimpleNamespace(type="file", path=f"lake/v1/{self.raw}", size=len(self.payload)),
            SimpleNamespace(type="file", path=f"lake/v1/{self.manifest}", size=len(self.mf_bytes)),
        ]
        self.info = SimpleNamespace(private=True)
        self.calls = []

    def call(self, nodes=None, doc_bytes=None, info=None):
        entries = self.nodes if nodes is None else nodes
        contents = self.mf_bytes if doc_bytes is None else doc_bytes
        bucket_info = self.info if info is None else info

        def get_info(bucket, *, token):
            self.calls.append("info")
            return bucket_info

        def list_tree(bucket, *, prefix, recursive, token):
            self.calls.append("list")
            return iter(entries)

        def download(bucket, *, files, token, raise_on_missing_files):
            self.calls.append("download")
            for _, name in files:
                Path(name).write_bytes(contents)

        return inventory(self.bucket, self.prefix, token="test-token",
                         get_info=get_info, list_tree=list_tree, download=download)

    def test_valid_pair(self):
        result = self.call()
        self.assertEqual((result.raw, result.manifests, result.orphan_raw), (1, 1, 0))
        self.assertEqual(self.calls, ["info", "list", "download"])

    def test_refuse_public_bucket_before_listing(self):
        with self.assertRaises(ValueError):
            self.call(info=SimpleNamespace(private=False))
        self.assertEqual(self.calls, ["info"])

    def test_refuse_manifest_without_raw(self):
        with self.assertRaisesRegex(ValueError, "missing Raw"):
            self.call(nodes=self.nodes[1:])

    def test_refuse_raw_without_manifest(self):
        with self.assertRaisesRegex(ValueError, "Raw without manifest"):
            self.call(nodes=self.nodes[:1])

    def test_refuse_wrong_metadata_size(self):
        changed = dict(self.doc, bytes=3)
        blob = json.dumps(changed).encode()
        nodes = [self.nodes[0], SimpleNamespace(type="file", path=self.nodes[1].path, size=len(blob))]
        with self.assertRaisesRegex(ValueError, "size/digest"):
            self.call(nodes=nodes, doc_bytes=blob)

    def test_refuse_path_traversal(self):
        changed = dict(self.doc, file="data/raw/../../etc/passwd")
        blob = json.dumps(changed).encode()
        nodes = [self.nodes[0], SimpleNamespace(type="file", path=self.nodes[1].path, size=len(blob))]
        with self.assertRaisesRegex(ValueError, "unsafe"):
            self.call(nodes=nodes, doc_bytes=blob)

    def test_refuse_malformed_sha(self):
        changed = dict(self.doc, sha256="wrong")
        blob = json.dumps(changed).encode()
        nodes = [self.nodes[0], SimpleNamespace(type="file", path=self.nodes[1].path, size=len(blob))]
        with self.assertRaisesRegex(ValueError, "size/digest"):
            self.call(nodes=nodes, doc_bytes=blob)

    def test_refuse_duplicate_key(self):
        with self.assertRaisesRegex(ValueError, "duplicate"):
            self.call(nodes=self.nodes + [self.nodes[0]])

    def test_refuse_invalid_prefix(self):
        with self.assertRaises(ValueError):
            inventory(self.bucket, "../lake", token="x", get_info=lambda *a, **kw: None,
                      list_tree=None, download=None)

    def test_empty_private_prefix(self):
        result = self.call(nodes=[])
        self.assertEqual(result.raw, 0)
        self.assertEqual(result.manifests, 0)
        self.assertEqual(self.calls, ["info", "list"])

    def test_no_token_skips_without_cloud_calls(self):
        from unittest.mock import patch
        with patch.dict("os.environ", {"HF_TOKEN": ""}):
            self.assertEqual(main([]), 0)

    def test_scoped_inventory_selects_target_day_and_ignores_out_of_scope_orphan(self):
        raw_05 = "data/raw/openaq/hours/sensor=21632/year=2024/month=11/day=05/page=0001.json"
        mf_05 = "data/raw/openaq/manifests/sensor=21632/year=2024/month=11/day=05/page=0001.manifest.json"
        orphan_08 = "data/raw/openaq/hours/sensor=13502154/year=2026/month=11/day=08/page=0001.json"
        payload = b'{"results":[]}'
        doc = {
            "file": raw_05, "bytes": len(payload),
            "sha256": hashlib.sha256(payload).hexdigest(),
            "status": "empty",
        }
        mf_bytes = json.dumps(doc).encode()
        nodes = [
            SimpleNamespace(type="file", path=f"lake/v1/{raw_05}", size=len(payload)),
            SimpleNamespace(type="file", path=f"lake/v1/{mf_05}", size=len(mf_bytes)),
            SimpleNamespace(type="file", path=f"lake/v1/{orphan_08}", size=19221),
        ]
        seen_prefix = []

        def list_tree(bucket, *, prefix, recursive, token):
            seen_prefix.append(prefix)
            return iter(nodes)

        def download(bucket, *, files, token, raise_on_missing_files):
            for _, name in files:
                Path(name).write_bytes(mf_bytes)

        res = inventory(
            self.bucket, self.prefix, token="test-token",
            get_info=lambda b, *, token: self.info,
            list_tree=list_tree, download=download,
            scope_source="openaq", scope_day="2024-11-05",
        )
        self.assertEqual(seen_prefix, ["lake/v1/data/raw/openaq/"])
        self.assertEqual((res.raw, res.manifests, res.orphan_raw), (1, 1, 0))

    def test_scoped_inventory_still_fails_closed_on_in_scope_orphan(self):
        orphan_08 = "data/raw/openaq/hours/sensor=13502154/year=2026/month=11/day=08/page=0001.json"
        nodes = [SimpleNamespace(type="file", path=f"lake/v1/{orphan_08}", size=19221)]
        with self.assertRaisesRegex(ValueError, "Raw without manifest"):
            inventory(
                self.bucket, self.prefix, token="test-token",
                get_info=lambda b, *, token: self.info,
                list_tree=lambda b, *, prefix, recursive, token: iter(nodes),
                download=lambda *a, **kw: None,
                scope_source="openaq", scope_day="2026-11-08",
            )

    def test_scoped_inventory_firms_uses_month_partition(self):
        raw_nov = "data/raw/nasa_firms/VIIRS_NOAA20_NRT/VN_BBOX/year=2026/month=11/a.csv"
        mf_nov = "data/raw/nasa_firms/manifests/VIIRS_NOAA20_NRT/VN_BBOX/year=2026/month=11/a.manifest.json"
        other_dec = "data/raw/nasa_firms/VIIRS_NOAA20_NRT/VN_BBOX/year=2026/month=12/b.csv"
        payload = b"lat,lon\n"
        doc = {"file": raw_nov, "bytes": len(payload), "sha256": hashlib.sha256(payload).hexdigest(), "status": "success"}
        mf_bytes = json.dumps(doc).encode()
        nodes = [
            SimpleNamespace(type="file", path=f"lake/v1/{raw_nov}", size=len(payload)),
            SimpleNamespace(type="file", path=f"lake/v1/{mf_nov}", size=len(mf_bytes)),
            SimpleNamespace(type="file", path=f"lake/v1/{other_dec}", size=99),
        ]
        res = inventory(
            self.bucket, self.prefix, token="test-token",
            get_info=lambda b, *, token: self.info,
            list_tree=lambda b, *, prefix, recursive, token: iter(nodes),
            download=lambda b, *, files, token, raise_on_missing_files: [Path(p).write_bytes(mf_bytes) for _, p in files],
            scope_source="firms", scope_day="2026-11-16",
        )
        self.assertEqual((res.raw, res.manifests, res.orphan_raw), (1, 1, 0))

    def test_scoped_inventory_rejects_partial_or_invalid_scope(self):
        noop = lambda *a, **kw: None
        with self.assertRaisesRegex(ValueError, "provided together"):
            inventory(self.bucket, self.prefix, token="t", get_info=noop, list_tree=noop, download=noop, scope_source="openaq")
        with self.assertRaisesRegex(ValueError, "invalid scope source"):
            inventory(self.bucket, self.prefix, token="t", get_info=noop, list_tree=noop, download=noop, scope_source="bad", scope_day="2026-11-16")
        with self.assertRaisesRegex(ValueError, "invalid scope day"):
            inventory(self.bucket, self.prefix, token="t", get_info=noop, list_tree=noop, download=noop, scope_source="openaq", scope_day="2026-02-30")

    def test_scoped_inventory_empty_day_makes_no_downloads(self):
        calls = []
        res = inventory(
            self.bucket, self.prefix, token="test-token",
            get_info=lambda b, *, token: self.info,
            list_tree=lambda b, *, prefix, recursive, token: iter([]),
            download=lambda *a, **kw: calls.append("download"),
            scope_source="era5", scope_day="2026-11-29",
        )
        self.assertEqual((res.raw, res.manifests, res.orphan_raw, res.bytes_indexed), (0, 0, 0, 0))
        self.assertEqual(calls, [])


if __name__ == "__main__":
    unittest.main()
