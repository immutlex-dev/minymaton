#!/usr/bin/env python3
"""Check OAuth queue compatibility using separately built old/new server binaries."""

import argparse
import hashlib
import json
from pathlib import Path
import secrets
import signal
import sqlite3
import subprocess
import tempfile
import unittest
import urllib.error
import urllib.request


class Server:
    def __init__(self, binary, directory, oauth=False):
        self.directory = directory
        self.errors = tempfile.TemporaryFile()
        command = [
            str(binary), "--listen", "127.0.0.1:0",
            "--db", str(directory / "queue.sqlite3"),
            "--bearer-token-file", str(directory / "tokens.conf"),
        ]
        if oauth:
            command.extend(["--oauth-config", str(directory / "oauth.toml")])
        self.process = subprocess.Popen(
            command, stdout=subprocess.PIPE, stderr=self.errors, text=True
        )
        line = self.process.stdout.readline()
        if not line.startswith("listening on "):
            self.process.wait()
            self.process.stdout.close()
            self.errors.seek(0)
            diagnostic = self.errors.read().decode()
            self.errors.close()
            raise AssertionError(f"server refused startup: {diagnostic}")
        self.url = line.removeprefix("listening on ").strip()
        self.session = None
        try:
            self.request({
                "jsonrpc": "2.0", "id": 0, "method": "initialize",
                "params": {
                    "protocolVersion": "2025-11-25", "capabilities": {},
                    "clientInfo": {"name": "compatibility", "version": "0"},
                },
            })
            self.request({"jsonrpc": "2.0", "method": "notifications/initialized"})
        except (urllib.error.URLError, ValueError, KeyError):
            self.close()
            raise

    def call(self, name, arguments):
        result = self.request({
            "jsonrpc": "2.0", "id": 1, "method": "tools/call",
            "params": {"name": name, "arguments": arguments},
        })
        assert "error" not in result, "MCP request failed"
        return result["result"]

    def request(self, payload):
        token = (self.directory / "tokens.conf").read_text().split("\t")[1].strip()
        body = json.dumps(payload).encode()
        headers = {
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
            "Mcp-Protocol-Version": "2025-11-25",
        }
        if self.session:
            headers["Mcp-Session-Id"] = self.session
        request = urllib.request.Request(self.url, data=body, headers=headers)
        with urllib.request.urlopen(request) as response:
            self.session = response.headers.get("mcp-session-id", self.session)
            raw = response.read().decode()
        if not raw:
            return None
        if raw.startswith("event:") or raw.startswith("data:"):
            raw = next(line[6:] for line in raw.splitlines() if line.startswith("data: "))
        return json.loads(raw)

    def close(self):
        self.process.send_signal(signal.SIGINT)
        self.process.wait()
        self.process.stdout.close()
        self.errors.close()
        with sqlite3.connect(self.directory / "queue.sqlite3") as connection:
            connection.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchall()
        connection.close()


class Compatibility(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(
            prefix="compatibility-", dir=OPTIONS.work_dir
        )
        self.addCleanup(self.temporary.cleanup)
        self.directory = Path(self.temporary.name)
        (self.directory / "tokens.conf").write_text(f"owner\t{secrets.token_hex(32)}\n")
        (self.directory / "github-secret").write_text(secrets.token_hex(32))
        (self.directory / "oauth.toml").write_text(
            'issuer = "http://127.0.0.1:30000"\n'
            'resource = "http://127.0.0.1:30000/minymaton/mcp"\n'
            f'grant_db = "{self.directory / "grants.sqlite3"}"\n'
            '[github]\nclient_id = "compatibility-fixture"\n'
            f'client_secret_file = "{self.directory / "github-secret"}"\n'
            'authorize_url = "http://127.0.0.1:1/authorize"\n'
            'token_url = "http://127.0.0.1:1/token"\n'
            'user_url = "http://127.0.0.1:1/user"\n'
            '[[subject]]\ngithub_id = 12345\ncaller = "owner"\n'
        )
        baseline = Server(OPTIONS.baseline, self.directory)
        try:
            baseline.call("stream", {"action": "create", "name": "preserved"})
        finally:
            baseline.close()
        self.before = self.digest()

    def digest(self):
        return hashlib.sha256((self.directory / "queue.sqlite3").read_bytes()).hexdigest()

    def reopen(self, binary, oauth):
        server = Server(binary, self.directory, oauth)
        try:
            result = server.call("stream", {"action": "list"})
            serialized = json.dumps(result)
            self.assertIn("preserved", serialized)
        finally:
            server.close()

    def test_existing_queue_without_oauth_is_unchanged(self):
        self.reopen(OPTIONS.candidate, False)
        self.assertEqual(self.before, self.digest())
        self.assertFalse((self.directory / "grants.sqlite3").exists())

    def test_existing_queue_with_oauth_is_unchanged(self):
        self.reopen(OPTIONS.candidate, True)
        self.assertEqual(self.before, self.digest())
        self.assertTrue((self.directory / "grants.sqlite3").exists())

    def test_old_binary_reopens_queue_after_oauth(self):
        self.reopen(OPTIONS.candidate, True)
        self.reopen(OPTIONS.baseline, False)
        self.assertEqual(self.before, self.digest())


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", required=True, type=Path)
    parser.add_argument("--candidate", required=True, type=Path)
    parser.add_argument("--work-dir", required=True, type=Path)
    parser.add_argument("--baseline-only", action="store_true")
    OPTIONS = parser.parse_args()
    OPTIONS.work_dir.mkdir(exist_ok=True)
    loader = unittest.TestLoader()
    suite = (
        loader.loadTestsFromName(
            "test_existing_queue_without_oauth_is_unchanged", Compatibility
        )
        if OPTIONS.baseline_only
        else loader.loadTestsFromTestCase(Compatibility)
    )
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    failed = len(result.failures) + len(result.errors)
    print(f"{result.testsRun - failed} passed; {failed} failed")
    raise SystemExit(0 if result.wasSuccessful() else 1)
