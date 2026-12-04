"""Stable project root, independent of module location."""
from pathlib import Path
ROOT = Path(__file__).resolve().parents[2]
