"""Regression coverage for Python heredocs after shfmt inserts redirect spacing."""

import importlib.util
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

SCRIPT = Path(__file__).resolve().parents[1] / "format-python-heredocs.py"
SPEC = importlib.util.spec_from_file_location("format_python_heredocs", SCRIPT)
formatter = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(formatter)


class HeredocFormattingTests(unittest.TestCase):
    def test_check_catches_invalid_python_with_both_redirect_styles(self):
        for redirect in ("<<'PY'", "<< 'PY'"):
            with self.subTest(redirect=redirect), tempfile.TemporaryDirectory() as directory:
                path = Path(directory) / "fixture.sh"
                source = f"#!/usr/bin/env bash\npython3 - {redirect}\ninvalid python\nPY\n"
                path.write_text(source, encoding="utf-8")
                with patch.object(formatter, "run_ruff", side_effect=RuntimeError("lint failed")):
                    with self.assertRaisesRegex(RuntimeError, "lint failed"):
                        formatter.format_file(path, "ruff", check=True)
                self.assertEqual(path.read_text(encoding="utf-8"), source)

    def test_write_preserves_surrounding_shell_and_quoted_delimiter(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "fixture.sh"
            source = "set -euo pipefail\npython3 - << 'PY'\nvalue=1\nPY\necho done\n"
            path.write_text(source, encoding="utf-8")
            with patch.object(formatter, "run_ruff", return_value="value = 1\n"):
                formatter.format_file(path, "ruff", check=False)
            self.assertEqual(
                path.read_text(encoding="utf-8"), source.replace("value=1", "value = 1")
            )

    def test_non_python_heredoc_is_untouched(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "fixture.sh"
            source = "cat << 'TEXT'\nnot Python\nTEXT\n"
            path.write_text(source, encoding="utf-8")
            with patch.object(formatter, "run_ruff") as run:
                formatter.format_file(path, "ruff", check=False)
                run.assert_not_called()
            self.assertEqual(path.read_text(encoding="utf-8"), source)


if __name__ == "__main__":
    unittest.main()
