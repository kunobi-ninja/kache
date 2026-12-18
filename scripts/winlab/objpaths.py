"""Print the printable strings in an object that name the checkout or the map target."""

import re
import sys

data = open(sys.argv[1], "rb").read()
seen = []
for run in re.findall(rb"[\x20-\x7e]{6,}", data):
    text = run.decode("ascii")
    low = text.lower()
    if "pm\\" in low or "pm/" in low or "kache-root" in low or "_temp" in low:
        if text not in seen:
            seen.append(text)
print(f"  size {len(data)} bytes, {len(seen)} path strings")
for text in seen[:30]:
    print("   ", text[:400])
