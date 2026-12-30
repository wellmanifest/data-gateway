from __future__ import annotations

import importlib
import json
import os
import re
import sys
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from typing import Any
from unittest import mock

ROOT = Path(__file__).resolve().parent.parent
PACKAGE_DIR = ROOT / "data_gateway"
MANIFEST_PATH = PACKAGE_DIR / "dockuri.json"

if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from data_gateway.upstream import UpstreamError

EXPECTED_OPERATION_IDS = {
    "locate_data_gateway_upstream",
    "verify_data_gateway_upstream",
    "utc_now_data_gateway",
    "handle_data_gateway_mcp_message",
}
ALLOWED_EFFECTS = {"pure", "read"}
UTC_STAMP_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$")


def _reject_duplicate_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"Duplicate JSON key: {key}")
        result[key] = value
    return result


def _load_manifest() -> dict[str, Any]:
    raw = MANIFEST_PATH.read_text(encoding="utf-8")
    data = json.loads(raw, object_pairs_hook=_reject_duplicate_keys)
    if not isinstance(data, dict):
        raise TypeError("Manifest root must be a JSON object")
    return data


def _resolve_runtime_ref(runtime_ref: str) -> Any:
    rel_path, attr_name = runtime_ref.split(":", 1)
    target = (ROOT / rel_path).resolve()
    pkg_root = PACKAGE_DIR.resolve()
    if not target.is_relative_to(pkg_root) or not target.is_file():
        raise AssertionError(
            f"runtimeRef outside data_gateway/ or missing: {runtime_ref}"
        )
    module = importlib.import_module(f"data_gateway.{target.stem}")
    fn = getattr(module, attr_name)
    if not callable(fn):
        raise TypeError(f"runtimeRef target is not callable: {runtime_ref}")
    return fn


class TestDockuriManifest(unittest.TestCase):
    def _assert_closed_output_schema(self, schema: Any, label: str) -> None:
        self.assertIsInstance(schema, dict, label)
        self.assertTrue(schema, label)
        for kw in ("anyOf", "oneOf"):
            branches = schema.get(kw)
            if isinstance(branches, list) and branches:
                for idx, branch in enumerate(branches):
                    self._assert_closed_output_schema(branch, f"{label}.{kw}[{idx}]")
                return
        schema_type = schema.get("type")
        type_list = (
            schema_type
            if isinstance(schema_type, list)
            else ([schema_type] if schema_type is not None else [])
        )
        if "object" in type_list:
            self.assertTrue(
                any(
                    key in schema
                    for key in ("properties", "required", "additionalProperties")
                ),
                f"{label} bare object",
            )
            additional = schema.get("additionalProperties")
            self.assertTrue(
                additional is False or (isinstance(additional, dict) and bool(additional)),
                f"{label} open object",
            )
            for prop_name, prop_schema in schema.get("properties", {}).items():
                self._assert_closed_output_schema(prop_schema, f"{label}.{prop_name}")
        if "array" in type_list:
            self.assertIsInstance(schema.get("items"), dict, f"{label} open array")
            self._assert_closed_output_schema(schema["items"], f"{label}.items")
        self.assertTrue(
            type_list or "const" in schema or "enum" in schema,
            f"{label} unconstrained",
        )

    def test_manifest_is_closed_pure_and_non_authoritative(self) -> None:
        manifest = _load_manifest()
        self.assertEqual(manifest.get("schema"), "wellmanifest.dockuri/manifest/v1")
        self.assertEqual(manifest.get("app"), "wellmanifest-data-gateway")
        self.assertEqual(
            manifest.get("repository"), "https://github.com/wellmanifest/data-gateway"
        )
        self.assertEqual(manifest.get("authority"), "catalog_only_no_execution_grant")
        self.assertIs(manifest.get("grants_execution_authority"), False)

        operations = manifest.get("operations")
        self.assertIsInstance(operations, list)
        self.assertEqual(len(operations), 4)

        seen_ids: set[str] = set()
        seen_uris: set[str] = set()
        for op in operations:
            self.assertIsInstance(op, dict)
            op_id = op.get("id")
            uri = op.get("uri")
            effects = op.get("effects")
            schema = op.get("inputSchema")
            self.assertIsInstance(op_id, str)
            self.assertNotIn(op_id, seen_ids)
            seen_ids.add(op_id)

            self.assertIsInstance(uri, str)
            self.assertTrue(uri.startswith("proc://wellmanifest-data-gateway/"))
            self.assertTrue(uri.endswith("/v1"))
            self.assertNotIn(uri, seen_uris)
            seen_uris.add(uri)

            self.assertIsInstance(effects, list)
            self.assertTrue(effects)
            self.assertTrue(set(effects).issubset(ALLOWED_EFFECTS))

            self.assertIsInstance(schema, dict)
            self.assertEqual(schema.get("type"), "object")
            self.assertIs(schema.get("additionalProperties"), False)
            self._assert_closed_output_schema(op.get("outputSchema"), f"{op_id}.outputSchema")

        self.assertEqual(seen_ids, EXPECTED_OPERATION_IDS)

    def test_runtime_refs_resolve_and_invoke_all_four_operations(self) -> None:
        manifest = _load_manifest()
        callables = {
            op["id"]: _resolve_runtime_ref(op["runtimeRef"])
            for op in manifest["operations"]
        }
        self.assertEqual(set(callables.keys()), EXPECTED_OPERATION_IDS)

        locate = callables["locate_data_gateway_upstream"]
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop("DATA_PLANE_ROOT", None)
            default_path = locate("dataPlane")
            self.assertTrue(
                str(default_path).endswith("build/upstream/dataPlane"),
                f"Unexpected default upstream path: {default_path}",
            )
        with tempfile.TemporaryDirectory() as tmp_dir:
            expected_root = Path(tmp_dir).resolve()
            with mock.patch.dict(
                os.environ, {"DATA_PLANE_ROOT": str(expected_root)}, clear=False
            ):
                self.assertEqual(locate("dataPlane"), expected_root)

        verify = callables["verify_data_gateway_upstream"]
        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp_path = Path(tmp_dir)
            with self.assertRaises(UpstreamError):
                verify("dataPlane", tmp_path / "missing")
            with self.assertRaises(UpstreamError):
                verify("dataPlane", tmp_path)

        utc_now = callables["utc_now_data_gateway"]
        stamp = utc_now()
        self.assertRegex(stamp, UTC_STAMP_RE)
        parsed = datetime.fromisoformat(stamp)
        self.assertEqual(parsed.utcoffset().total_seconds(), 0)

        handle = callables["handle_data_gateway_mcp_message"]
        init_resp = handle(None, {"jsonrpc": "2.0", "id": 1, "method": "initialize"})
        self.assertEqual(init_resp["result"]["serverInfo"]["name"], "data-gateway")
        self.assertEqual(init_resp["result"]["protocolVersion"], "2025-06-18")

        ping_resp = handle(None, {"jsonrpc": "2.0", "id": 2, "method": "ping"})
        self.assertEqual(ping_resp["result"], {})

        tools_resp = handle(None, {"jsonrpc": "2.0", "id": 3, "method": "tools/list"})
        tools = tools_resp["result"]["tools"]
        self.assertEqual(len(tools), 1)
        self.assertEqual(tools[0]["name"], "line.execute")
        self.assertIs(tools[0]["inputSchema"]["additionalProperties"], False)

        self.assertIsNone(handle(None, {"jsonrpc": "2.0", "method": "notifications/initialized"}))

        invalid_resp = handle(None, "not-a-dict")
        self.assertEqual(invalid_resp["error"]["code"], -32600)

        missing_rpc_resp = handle(None, {"id": 4, "method": "ping"})
        self.assertEqual(missing_rpc_resp["error"]["code"], -32600)

        unknown_tool_resp = handle(
            None,
            {
                "jsonrpc": "2.0",
                "id": 5,
                "method": "tools/call",
                "params": {"name": "unknown.tool", "arguments": {}},
            },
        )
        self.assertEqual(unknown_tool_resp["error"]["code"], -32602)
