import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


ENGINE = Path(__file__).resolve().parents[1] / "overnight_engine.py"
OFFLINE_MAIN = """
import runpy
import sys

def reject_network(event, _args):
    if event in {
        "socket.connect", "socket.getaddrinfo", "socket.gethostbyname",
        "socket.gethostbyaddr", "socket.getnameinfo", "socket.sendto",
    }:
        raise SystemExit(f"Unexpected network activity in CLI smoke test: {event}")

sys.addaudithook(reject_network)
sys.argv = sys.argv[1:]
runpy.run_path(sys.argv[0], run_name="__main__")
"""


class CliSmokeTest(unittest.TestCase):
    def test_help_runs_offline_without_modifying_state(self):
        with tempfile.TemporaryDirectory() as directory:
            sandbox = Path(directory)
            script = sandbox / ENGINE.name
            shutil.copyfile(ENGINE, script)
            state = sandbox / "state.json"
            initial_state = b'{"history": {}}\n'
            state.write_bytes(initial_state)

            result = subprocess.run(
                [sys.executable, "-I", "-B", "-X", "utf8", "-c", OFFLINE_MAIN, str(script), "--help"],
                cwd=sandbox,
                capture_output=True,
                encoding="utf-8",
                timeout=30,
            )

            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertIn("usage:", result.stdout.lower())
            self.assertIn("--date", result.stdout)
            self.assertIn("--reset", result.stdout)
            self.assertEqual(state.read_bytes(), initial_state)
            self.assertEqual({p.name for p in sandbox.iterdir()}, {ENGINE.name, "state.json"})


if __name__ == "__main__":
    unittest.main()
