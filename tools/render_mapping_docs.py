"""Regenerate docs/source-to-target-mapping.md from the mapping YAML files.

    python tools/render_mapping_docs.py

CI fails if the committed document doesn't match the YAML (docs can't drift from code).
"""
from pathlib import Path

from commerce_platform.mapping import load_mappings, render_markdown

OUT = Path(__file__).resolve().parents[1] / "docs" / "source-to-target-mapping.md"

if __name__ == "__main__":
    OUT.write_text(render_markdown(load_mappings()) + "\n")
    print(f"wrote {OUT}")
