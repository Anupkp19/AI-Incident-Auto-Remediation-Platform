"""Test setup: make every service package importable without installing it."""

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
for svc in (ROOT / "services").iterdir():
    if svc.is_dir():
        sys.path.insert(0, str(svc))
sys.path.insert(0, str(ROOT / "libs" / "common"))
