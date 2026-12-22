"""Offline package contract checks. No harness, Hub or installed plugins required."""
import json
import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RETIRED = {"session_info", "list_agents", "message_client_session", "wake_session",
           "channel_clear", "manage_connectors", "agent_bridge_guide"}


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

    def test_antigravity_bundled_commands_and_caller_contract(self):
        root = ROOT / "connectors/antigravity"
        self.check_mcp(root / "mcp_config.json")
        self.assertEqual(read_json(root / "plugin.json")["name"], "oab")
        bodies = {}
        for name in ("send", "peers", "inbox", "setup"):
            raw = (root / "commands" / f"{name}.md").read_text(encoding="utf-8")
            frontmatter, bodies[name] = raw.split("---\n", 2)[1:]
            self.assertIn("allowed-tools:", frontmatter)
        skill = (root / "skills/agent-bridge/SKILL.md").read_text(encoding="utf-8")
        for body in (skill, bodies["send"], bodies["inbox"]):
            self.assertIn("fromAgentId", body)
        for key in ("pendingMessageIds", "conversationId", "replyTo", "messageId"):
            self.assertIn(key, bodies["inbox"])
        for name in ("find_sessions", "send", "channel_inbox", "reply"):
            self.assertIn(name, skill)
        for stale in ("replyWith", "peerType", "oab codex start", "pnpm build", "npm install -g"):
            self.assertNotIn(stale, "\n".join([skill, *bodies.values()]))
        self.assertIn("oab setup antigravity --desktop", bodies["setup"])

    def test_instructions_name_only_published_tools(self):
        """An agent can only call what tools/list returns, whatever a prompt says."""
        source = (ROOT / "backend/crates/oab-protocol/src/mcp.rs").read_text(encoding="utf-8")
        published = set(re.findall(r'"name": "(\w+)",\s+"description"', source))
        self.assertIn("find_sessions", published)
        self.assertFalse(published & RETIRED)
        # Names in the same `snake_case` that are not tools. A new one goes here or is a stale tool.
        states = {"surrogate_online", "delivered_to_bridge", "native_inserted"}
        prompts = [ROOT / "AGENTS.md", *(ROOT / "connectors").rglob("*.md"), *(ROOT / ".opencode").rglob("*.md")]
        code = [*(ROOT / "integrations/herdr/mods").rglob("*.js"),
                ROOT / "backend/crates/oab-connectors/src/prompt.rs", ROOT / "backend/crates/oab-cli/src/antigravity.rs"]
        for file in prompts + code:
            text = file.read_text(encoding="utf-8")
            with self.subTest(file=file.relative_to(ROOT).as_posix()):
                if file in prompts:
                    self.assertLessEqual(set(re.findall(r"`([a-z]+(?:_[a-z]+)+)\b", text)), published | states)
                self.assertLessEqual(set(re.findall(r"mcp__open-agent-bridge__(\w+)", text)), published)
                self.assertFalse(RETIRED & set(re.findall(r"\w+", text)))

    def test_documents_link_to_files_and_do_not_describe_v1(self):
        """People and agents follow these pages. Archives and changelogs may name what is gone."""
        skipped = {"node_modules", "target", "dist", ".worktrees"}
        pages = [file for file in ROOT.rglob("*.md") if not skipped & set(file.relative_to(ROOT).parts)]
        self.assertIn(ROOT / "docs/cli.md", pages)
        for file in pages:
            text = file.read_text(encoding="utf-8")
            with self.subTest(file=file.relative_to(ROOT).as_posix()):
                for link in re.findall(r"\]\(([^)#\s]+)[^)]*\)", text):
                    if not re.match(r"[a-z]+:", link):
                        self.assertTrue((file.parent / link).exists(), link)
                if "archive" not in file.parts and file.name != "CHANGELOG.md":
                    self.assertFalse(RETIRED & set(re.findall(r"\w+", text)))
                    self.assertNotIn("dist/cli", text)

    def test_codex_direct_directory(self):
        self.check_codex(ROOT / "connectors/codex", "oab")


if __name__ == "__main__":
    unittest.main()
