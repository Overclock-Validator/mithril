import hashlib
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile
import unittest


class DashboardBundleTest(unittest.TestCase):
    def test_api_only_bundle(self):
        command = [sys.executable, Path(__file__).with_name("dashboard-bundle.py")]
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            binaries = ("mithril", "mithril-dashboard", "mithril-dashboard-collect")
            for name in binaries:
                (root / name).write_text(name)
            output = root / "api.tar.gz"
            subprocess.run([*command, "--api-only", root, output], check=True, capture_output=True)
            with tarfile.open(output) as archive:
                names = archive.getnames()
                self.assertFalse(any(name.startswith("dist/") for name in names))
                self.assertIn("examples/dashboard/mithril-dashboard.service", names)
                self.assertIn("scripts/dashboard-voting.py", names)
                for name in binaries:
                    self.assertEqual(archive.getmember("bin/" + name).mode, 0o755)
                expected = b"".join(
                    f"{hashlib.sha256(archive.extractfile(name).read()).hexdigest()}  {name}\n".encode()
                    for name in names if name != "SHA256SUMS"
                )
                self.assertEqual(archive.extractfile("SHA256SUMS").read(), expected)

            other = root / "other.tar.gz"
            for arguments in (("--api-only", root, output), (root, other),
                              (root, root, other), ("--api-only", root, root, other)):
                with self.subTest(arguments=arguments):
                    self.assertNotEqual(subprocess.run([*command, *arguments], capture_output=True).returncode, 0)
                    self.assertFalse(other.exists())


if __name__ == "__main__":
    unittest.main()
