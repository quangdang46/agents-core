#!/usr/bin/env python3
"""Fail on broken relative markdown links (docs CI)."""
import pathlib, re, sys
root = pathlib.Path(__file__).resolve().parent.parent
broken = []
for md in sorted(root.rglob("*.md")):
    if "target" in md.parts:
        continue
    text = md.read_text(errors="replace")
    for target in re.findall(r"\]\(([^)\s]+)\)", text):
        if target.startswith(("http://", "https://", "mailto:", "#")):
            continue
        path = target.split("#")[0]
        if path and not (md.parent / path).exists():
            broken.append(f"{md.relative_to(root)}: {target}")
if broken:
    print("\n".join(broken))
    sys.exit(1)
print("doc links ok")
