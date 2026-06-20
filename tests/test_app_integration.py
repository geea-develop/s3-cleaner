"""Tests for app.py integration — validates CLI commands are correct."""
import subprocess
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).parent.parent


def test_scan_subcommand_exists():
    """The subcommand invoked by app.py must be accepted by s3_analyzer.py."""
    result = subprocess.run(
        [sys.executable, "src/s3_analyzer.py", "duplicates", "--help"],
        capture_output=True, text=True, cwd=str(PROJECT_ROOT),
    )
    assert result.returncode == 0, f"'duplicates' subcommand not recognized:\n{result.stderr}"


def test_scan_subcommand_accepts_db_flag():
    """The --db flag must be accepted by the duplicates subcommand (expects a directory path)."""
    result = subprocess.run(
        [sys.executable, "src/s3_analyzer.py", "duplicates", "--help"],
        capture_output=True, text=True, cwd=str(PROJECT_ROOT),
    )
    assert "--db" in result.stdout


def test_scan_subcommand_accepts_resume_flag():
    """The --resume flag must be accepted by the duplicates subcommand."""
    result = subprocess.run(
        [sys.executable, "src/s3_analyzer.py", "duplicates", "--help"],
        capture_output=True, text=True, cwd=str(PROJECT_ROOT),
    )
    assert "--resume" in result.stdout
