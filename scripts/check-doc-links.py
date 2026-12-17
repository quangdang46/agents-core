#!/usr/bin/env python3
"""Fail on broken relative markdown links and anchors (docs CI).

Anchor validation follows GitHub's heading slug rules
(lowercase, punctuation dropped, spaces to hyphens, duplicate
headings suffixed -1, -2, ...). Same-file `#anchor` links and
cross-file `path.md#anchor` links are both checked; links into
non-markdown files only check existence.
"""
import pathlib, re, sys, urllib.parse

root = pathlib.Path(__file__).resolve().parent.parent

def slugify(heading):
    # Strip inline markdown (code, links, emphasis) to its text.
    text = re.sub(r"\[([^\]]*)\]\([^)]*\)", r"\1", heading)
    text = text.replace("`", "").replace("*", "").replace("_", " ")
    text = text.strip().lower()
    text = re.sub(r"[^\w\- ]", "", text, flags=re.UNICODE)
    return text.replace(" ", "-")

def anchors_of(path, cache):
    if path in cache:
        return cache[path]
    anchors = set()
    counts = {}
    in_fence = False
    for line in path.read_text(errors="replace").splitlines():
        if line.lstrip().startswith("```"):
            in_fence = not in_fence
            continue
        if in_fence:
            continue
        m = re.match(r"#{1,6}\s+(.*\S)\s*#*\s*$", line)
        if not m:
            continue
        slug = slugify(m.group(1))
        n = counts.get(slug, 0)
        counts[slug] = n + 1
        anchors.add(slug if n == 0 else f"{slug}-{n}")
    cache[path] = anchors
    return anchors

broken = []
cache = {}
for md in sorted(root.rglob("*.md")):
    if "target" in md.parts or ".git" in md.parts:
        continue
    text = md.read_text(errors="replace")
    # Drop fenced code blocks: example links in code are not links.
    text = re.sub(r"```.*?```", "", text, flags=re.DOTALL)
    for target in re.findall(r"\]\(([^)\s]+)\)", text):
        if target.startswith(("http://", "https://", "mailto:")):
            continue
        path_part, _, anchor = target.partition("#")
        anchor = urllib.parse.unquote(anchor)
        dest = md if not path_part else (md.parent / urllib.parse.unquote(path_part))
        if path_part and not dest.exists():
            broken.append(f"{md.relative_to(root)}: {target}")
            continue
        if anchor and dest.suffix == ".md":
            if anchor not in anchors_of(dest.resolve(), cache):
                broken.append(f"{md.relative_to(root)}: {target} (no such anchor)")
if broken:
    print("\n".join(broken))
    sys.exit(1)
print("doc links ok")
