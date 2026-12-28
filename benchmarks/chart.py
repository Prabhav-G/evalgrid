"""Draws a benchmark file as an SVG.  python benchmarks/chart.py benchmarks/one-round-trip.json"""

import json
import statistics
import sys
from pathlib import Path

COLORS = ["#257de0", "#f47230"]
INK, MUTED, GRID = "#191919", "#666666", "#e6e6e6"
LEFT, RIGHT, TOP, BOTTOM, WIDTH, HEIGHT = 64, 590, 66, 360, 720, 410


def main(path):
    data = json.loads(path.read_text())
    settings, runs = data["settings"], data["runs"]
    counts = sorted({run["workers"] for run in runs})
    builds = sorted({run["build"] for run in runs}, reverse=True)  # "before", then "after"
    per_worker = settings["slots"] * 1000 / settings["delay_ms"]
    most = per_worker * counts[-1]

    def x(workers):
        return LEFT + (RIGHT - LEFT) * workers / counts[-1]

    def y(rate):
        return BOTTOM - (BOTTOM - TOP) * rate / most

    def text(px, py, words, color=MUTED, anchor="start", size=12, weight=400):
        out.append(f'<text x="{px:.1f}" y="{py:.1f}" fill="{color}" text-anchor="{anchor}" font-size="{size}" '
                   f'font-weight="{weight}">{words}</text>')

    out = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {WIDTH} {HEIGHT}" '
           'font-family="system-ui, sans-serif" role="img" aria-label="Tasks per second by number of workers">',
           f'<rect width="{WIDTH}" height="{HEIGHT}" fill="#ffffff"/>']
    text(16, 26, "Tasks recorded per second, by number of workers", INK, size=16, weight=600)
    text(16, 46, f"Fake {settings['delay_ms']} ms model, {settings['slots']} tasks at once per worker, "
                 "one coordinator. Median of 5 runs, bars show the range.")
    for rate in range(0, int(most) + 1, 2000):
        out.append(f'<path d="M{LEFT} {y(rate):.1f}H{RIGHT}" stroke="{GRID}"/>')
        text(LEFT - 8, y(rate) + 4, f"{rate:,}", anchor="end")
    for workers in counts:
        text(x(workers), BOTTOM + 20, workers, anchor="middle")
    text((LEFT + RIGHT) / 2, BOTTOM + 40, "Workers", anchor="middle")
    out.append(f'<path d="M{x(0):.1f} {y(0):.1f}L{x(counts[-1]):.1f} {y(most):.1f}" stroke="#9c9c9c" '
               'stroke-width="2" stroke-dasharray="5 5"/>')
    text(RIGHT + 12, y(most) + 4, "no overhead")
    for color, build in zip(COLORS, builds):
        rates = {n: [r["per_second"] for r in runs if (r["build"], r["workers"]) == (build, n)] for n in counts}
        middle = {n: statistics.median(rates[n]) for n in counts}
        points = "L".join(f"{x(n):.1f} {y(middle[n]):.1f}" for n in counts)
        out.append(f'<path d="M{points}" fill="none" stroke="{color}" stroke-width="2"/>')
        for n in counts:
            out.append(f'<path d="M{x(n):.1f} {y(min(rates[n])):.1f}V{y(max(rates[n])):.1f}" stroke="{color}" '
                       'stroke-width="2"/>')
            out.append(f'<circle cx="{x(n):.1f}" cy="{y(middle[n]):.1f}" r="4" fill="{color}" stroke="#ffffff" '
                       'stroke-width="2"/>')
        text(RIGHT + 12, y(middle[counts[-1]]) + 4, f"{build}: {middle[counts[-1]]:,.0f}", INK, weight=600)
    out.append("</svg>")
    path.with_suffix(".svg").write_text("\n".join(out) + "\n")


if __name__ == "__main__":
    main(Path(sys.argv[1]))
