"""Draw bench/results.svg from bench/results.json, both kept in the repository."""

import json
from pathlib import Path

HERE = Path(__file__).parent
results = json.loads((HERE / "results.json").read_text())
events = results.pop("task_events")
seconds = {name: events / r["events_per_second"] for name, r in results.items()}
longest = max(seconds.values())

rows = []
for i, (name, value) in enumerate(sorted(seconds.items(), key=lambda kv: kv[1])):
    y, width = 24 + i * 40, max(3, 440 * value / longest)
    kind = "ours" if name == "celery-stalk" else "theirs"
    rows.append(
        f'<text class="name {kind}" x="150" y="{y + 15}" text-anchor="end">{name}</text>'
        f'<rect class="{kind}" x="162" y="{y}" width="{width:.1f}" height="22" rx="2"/>'
        f'<text x="{170 + width:.1f}" y="{y + 15}">{value:.2f}s</text>'
    )
(HERE / "results.svg").write_text(
    f"""<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 680 108" role="img" \
aria-label="Time to process {events:,} events: {', '.join(f'{n} {s:.2f}s' for n, s in seconds.items())}">
<style>
text {{ font: 14px system-ui, sans-serif; fill: #57606a }}
.name.ours {{ font-weight: 700; fill: #1f2328 }}
rect.ours {{ fill: #2da44e }} rect.theirs {{ fill: #afb8c1 }}
@media (prefers-color-scheme: dark) {{
  text {{ fill: #9198a1 }} .name.ours {{ fill: #f0f6fc }} rect.theirs {{ fill: #59636e }}
}}
</style>
{chr(10).join(rows)}
</svg>
"""
)
