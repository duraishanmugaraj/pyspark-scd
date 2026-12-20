"""Fill docs/index.html with the real code and diagrams.

    python docs/build.py

<code data-src="scd/type2.py"></code> gets the file's text, HTML-escaped
(a Python module docstring is dropped).
<div data-svg="assets/hero.svg"></div> gets the SVG inlined.
Safe to run again: it replaces whatever is between the tags.
"""

import html
import os
import re

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
PAGE = os.path.join(ROOT, "docs", "index.html")


def read(rel):
    with open(os.path.join(ROOT, rel)) as f:
        return f.read()


def code(rel):
    text = read(rel)
    if rel.endswith(".py"):
        text = re.sub(r'\A"""[\s\S]*?"""\n+', "", text)
    return html.escape(text.strip("\n"), quote=False)


def svg(rel, seen):
    text = re.sub(r"<\?xml[^>]*>\s*", "", read(rel)).strip()
    n = seen[rel] = seen.get(rel, 0) + 1
    if n > 1:  # same diagram used twice on the page: keep its ids unique
        for name in re.findall(r'id="([^"]+)"', text):
            text = re.sub(
                rf'(["#\s]){re.escape(name)}(["\s)])', rf"\g<1>{name}-{n}\g<2>", text
            )
    return text


def main():
    seen = {}
    page = read(PAGE)
    page = re.sub(
        r'(<code[^>]*data-src="([^"]+)"[^>]*>)[\s\S]*?(</code>)',
        lambda m: m.group(1) + code(m.group(2)) + m.group(3),
        page,
    )
    page = re.sub(
        r'(<div[^>]*data-svg="([^"]+)"[^>]*>)[\s\S]*?(</div>)',
        lambda m: m.group(1) + svg(m.group(2), seen) + m.group(3),
        page,
    )
    with open(PAGE, "w") as f:
        f.write(page)
    print(f"updated {os.path.relpath(PAGE, ROOT)}")


if __name__ == "__main__":
    main()
