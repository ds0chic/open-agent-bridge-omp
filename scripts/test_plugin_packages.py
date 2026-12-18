"""Offline package contract checks. No harness, Hub or installed plugins required."""
import json
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def local(root, path):
    target = (root / path).resolve()
    if not path.startswith("./") or ".." in Path(path).parts or not target.is_relative_to(root):
        raise ValueError(f"not a bundled path: {path}")
    return target


class Packages(unittest.TestCase):
    def check_mcp(self, file):
        server = read_json(file)["mcpServers"]["open-agent-bridge"]
        self.assertEqual((server["command"], server["args"]), ("open-agent-bridge", ["mcp", "start"]))

    def check_codex(self, root, name):
        manifest = read_json(root / ".codex-plugin/plugin.json")
        self.assertEqual(name, manifest["name"])
        self.assertTrue(any(local(root, manifest["skills"]).glob("*/SKILL.md")))
        self.check_mcp(local(root, manifest["mcpServers"]))

    def test_claude_marketplace(self):
        entry, = read_json(ROOT / ".claude-plugin/marketplace.json")["plugins"]
        root = local(ROOT, entry["source"])
        self.assertEqual(entry["name"], read_json(root / ".claude-plugin/plugin.json")["name"])
        self.check_mcp(root / ".mcp.json")
        self.assertTrue(any((root / "skills").glob("*/SKILL.md")))

    def test_codex_marketplace(self):
        entry, = read_json(ROOT / ".agents/plugins/marketplace.json")["plugins"]
        self.assertEqual(entry["source"]["source"], "local")
        self.check_codex(local(ROOT, entry["source"]["path"]), entry["name"])

    def test_codex_direct_directory(self):
        self.check_codex(ROOT / "connectors/codex", "oab")


if __name__ == "__main__":
    unittest.main()
