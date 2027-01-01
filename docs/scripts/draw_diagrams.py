"""Draw the SVG diagrams in docs/diagrams. No packages needed: python docs/scripts/draw_diagrams.py

Every diagram is 880 units wide, which is about the width of a page on GitHub, so text
shows at its real size. Each has its own light background, so it also reads in dark mode.
"""

from html import escape
from pathlib import Path

OUT = Path(__file__).resolve().parent.parent / "diagrams"
WIDTH = 880
INK, SOFT, LINE = "#1f2328", "#59636e", "#6e7781"
# fill, border: the same meaning in every diagram
COLORS = {
    "code": ("#ddf4ff", "#0969da"),
    "model": ("#fbefff", "#8250df"),
    "person": ("#dafbe1", "#1a7f37"),
    "data": ("#fff8c5", "#9a6700"),
    "plain": ("#f6f8fa", "#818b98"),
}
FONT = "-apple-system, BlinkMacSystemFont, 'Segoe UI', 'Noto Sans', Helvetica, Arial, sans-serif"


class Drawing:
    def __init__(self, name, height, title, description):
        self.name, self.height = name, height
        self.parts = [
            f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {WIDTH} {height}" '
            f'width="{WIDTH}" height="{height}" role="img" aria-labelledby="t d" '
            f'font-family="{FONT}">',
            f'<title id="t">{escape(title)}</title><desc id="d">{escape(description)}</desc>',
            '<defs><marker id="arrow" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="8" '
            f'markerHeight="8" orient="auto-start-reverse"><path d="M0 0L10 5L0 10z" fill="{LINE}"/>'
            "</marker></defs>",
            f'<rect x=".5" y=".5" width="{WIDTH - 1}" height="{height - 1}" rx="10" fill="#ffffff" '
            'stroke="#d1d9e0"/>',
        ]

    def text(self, x, y, words, size=14, color=INK, weight=400, anchor="start", room=None):
        """`room` is the space the words must fit in. Widths are estimates, on the wide side."""
        width = len(words) * size * (0.56 if weight > 400 else 0.52)
        if room and width > room:
            raise ValueError(f"{self.name}: {words!r} needs {width:.0f}, has {room:.0f}")
        self.parts.append(
            f'<text x="{x}" y="{y}" font-size="{size}" font-weight="{weight}" fill="{color}" '
            f'text-anchor="{anchor}">{escape(words)}</text>'
        )

    def rect(self, x, y, w, h, kind, dashed=False):
        fill, border = COLORS[kind]
        dash = ' stroke-dasharray="6 4"' if dashed else ""
        self.parts.append(
            f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="8" fill="{fill}" '
            f'stroke="{border}" stroke-width="1.5"{dash}/>'
        )

    def box(self, x, y, w, h, title, lines=(), kind="code", dashed=False):
        """A box with a bold title and smaller lines, centered as one block."""
        self.rect(x, y, w, h, kind, dashed)
        top = y + (h - 16 - 19 * len(lines)) / 2 + 13
        self.text(x + w / 2, top, title, 16, INK, 600, "middle", w - 12)
        for number, line in enumerate(lines, 1):
            self.text(x + w / 2, top + 20 * number, line, 14, SOFT, 400, "middle", w - 12)

    def arrow(self, *points, dashed=False):
        path = " ".join(f"{x},{y}" for x, y in points)
        dash = ' stroke-dasharray="6 4"' if dashed else ""
        self.parts.append(
            f'<polyline points="{path}" fill="none" stroke="{LINE}" stroke-width="1.5" '
            f'marker-end="url(#arrow)"{dash}/>'
        )

    def key(self, y, items):
        x = 40
        for kind, words in items:
            self.rect(x, y - 12, 16, 14, kind)
            self.text(x + 24, y, words, 13, SOFT)
            x += 46 + len(words) * 7

    def save(self):
        OUT.mkdir(exist_ok=True)
        text = "\n".join([*self.parts, "</svg>"]) + "\n"
        (OUT / f"{self.name}.svg").write_text(text, encoding="utf-8", newline="\n")


def architecture():
    d = Drawing(
        "architecture",
        640,
        "From source tables to business tables",
        "Eight TPC-H source tables are copied to bronze, cleaned in silver, and combined into three "
        "gold tables. One job runs the three pipelines in order.",
    )
    rows = [
        ("Source", "samples.tpch", ["8 tables of generated", "retail data"], "plain",
         "customer, orders, lineitem, part, supplier,", "partsupp, nation, region"),
        ("Bronze", "retail.bronze", ["8 streaming tables,", "rows are only added"], "code",
         "Every source column, unchanged, plus the load", "time and the source name"),
        ("Silver", "retail.silver", ["8 streaming tables,", "one for each bronze table"], "code",
         "17 quality rules drop bad rows. The newest version", "of each customer and order wins"),
        ("Gold", "retail.gold", ["3 materialized views,", "one for each question"], "data",
         "Revenue by region and month, customer value,", "and product ranking"),
    ]
    for number, (layer, schema, lines, kind, first, second) in enumerate(rows):
        y = 30 + 134 * number
        d.box(40, y, 270, 92, f"{layer}: {schema}", lines, kind)
        d.rect(360, y, 480, 92, "plain")
        d.text(380, y + 40, first, 15, room=450)
        d.text(380, y + 62, second, 15, room=450)
        if number < 3:
            d.arrow((175, y + 92), (175, y + 132))
            d.text(190, y + 117, ["copy", "clean", "combine"][number], 14, SOFT)
    d.text(40, 572, "One job runs bronze, silver, then gold. A failed layer stops the ones after it.", 15, room=800)
    d.key(608, [("code", "detail rows"), ("data", "business tables"), ("plain", "source and notes")])
    d.save()


def two_ways():
    d = Drawing(
        "two-ways-to-run",
        350,
        "The same pipeline files run in two places",
        "On Databricks the files run as managed pipelines on samples.tpch. Locally a small stand-in "
        "runs the same files with Spark on data that DuckDB generates.",
    )
    d.box(310, 24, 260, 84, "Pipeline files", ["bronze.py, silver.py,", "and gold.py, unchanged"])
    d.arrow((370, 108), (370, 140), (220, 140), (220, 172))
    d.arrow((510, 108), (510, 140), (660, 140), (660, 172))
    d.box(40, 174, 360, 108, "Databricks", ["managed pipelines and a job", "samples.tpch, 43 million rows", "streaming tables and incremental loads"], "data")
    d.box(480, 174, 360, 108, "Your computer", ["run_local.py and Spark", "generated TPC-H, 87 thousand rows", "each table is built once, as a batch"], "person")
    d.text(40, 322, "CI runs the local way on every change. The Databricks way needs a workspace.", 15, room=800)
    d.save()


if __name__ == "__main__":
    for draw in (architecture, two_ways):
        draw()
