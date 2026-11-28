"""Expose the bundled R009 runtime, whose service scripts use top-level imports."""
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent / "p3"))
