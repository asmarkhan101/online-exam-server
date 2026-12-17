"""Generate publication-quality SVG charts directly from measured JSON experiment outputs."""

import json
import os


def _load_records():
    records = {}
    for path in (
        "logs/experiments/all_experiments.json",
        "logs/experiments/extra_experiments.json",
    ):
        if os.path.exists(path):
            with open(path, "r", encoding="utf-8") as fh:
                for row in json.load(fh):
                    records[row["experiment_label"]] = row
    return records


def _svg_header(width, height, title):
    return (
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" '
        f'viewBox="0 0 {width} {height}" style="font-family:Segoe UI,Arial,sans-serif;background:#ffffff;">'
        f'<rect width="{width}" height="{height}" fill="#ffffff" stroke="#e2e8f0" stroke-width="1"/>'
        f'<text x="{width/2}" y="28" text-anchor="middle" font-size="16" font-weight="700" fill="#0f172a">{title}</text>'
    )


def grouped_bar_chart(filename, title, categories, series_list, y_label, threshold=None):
    """Draw a clean grouped vertical bar chart with exact measured value labels."""
    width, height = 780, 400
    ml, mr, mt, mb = 78, 30, 62, 70
    pw = width - ml - mr
    ph = height - mt - mb

    max_val = max(
        [v for s in series_list for v in s["values"]] + ([threshold["value"]] if threshold else [1.0])
    )
    y_max = max_val * 1.18 if max_val > 0 else 10.0

    lines = [_svg_header(width, height, title)]

    # Legend
    lx = ml
    for s in series_list:
        lines.append(f'<rect x="{lx}" y="42" width="14" height="12" fill="{s["color"]}" rx="2"/>')
        lines.append(f'<text x="{lx+20}" y="52" font-size="12" fill="#334155">{s["name"]}</text>')
        lx += 20 + len(s["name"]) * 7.2 + 24

    # Y-axis gridlines & labels
    for i in range(6):
        frac = i / 5.0
        yv = y_max * frac
        yp = mt + ph - frac * ph
        lines.append(f'<line x1="{ml}" y1="{yp:.1f}" x2="{ml+pw}" y2="{yp:.1f}" stroke="#e2e8f0" stroke-width="1"/>')
        lines.append(f'<text x="{ml-8}" y="{yp+4:.1f}" text-anchor="end" font-size="11" fill="#475569">{yv:.0f}</text>')

    # Axes
    lines.append(f'<line x1="{ml}" y1="{mt}" x2="{ml}" y2="{mt+ph}" stroke="#64748b" stroke-width="1.5"/>')
    lines.append(f'<line x1="{ml}" y1="{mt+ph}" x2="{ml+pw}" y2="{mt+ph}" stroke="#64748b" stroke-width="1.5"/>')
    lines.append(
        f'<text x="20" y="{mt+ph/2}" text-anchor="middle" font-size="12" fill="#334155" '
        f'transform="rotate(-90 20 {mt+ph/2})">{y_label}</text>'
    )

    # Optional threshold line
    if threshold:
        ty = mt + ph - (threshold["value"] / y_max) * ph
        lines.append(
            f'<line x1="{ml}" y1="{ty:.1f}" x2="{ml+pw}" y2="{ty:.1f}" '
            f'stroke="#dc2626" stroke-width="1.5" stroke-dasharray="6,4"/>'
        )
        lines.append(
            f'<text x="{ml+pw-4}" y="{ty-5:.1f}" text-anchor="end" font-size="11" font-weight="600" fill="#dc2626">'
            f'{threshold["label"]}</text>'
        )

    # Bars
    n_cats = len(categories)
    n_ser = len(series_list)
    group_w = pw / n_cats
    bar_w = min(42.0, (group_w * 0.72) / max(1, n_ser))

    for ci, cat in enumerate(categories):
        gx = ml + ci * group_w + (group_w - n_ser * bar_w) / 2.0
        for si, s in enumerate(series_list):
            val = s["values"][ci]
            bh = (val / y_max) * ph
            bx = gx + si * bar_w
            by = mt + ph - bh
            lines.append(
                f'<rect x="{bx:.1f}" y="{by:.1f}" width="{bar_w-2:.1f}" height="{bh:.1f}" '
                f'fill="{s["color"]}" rx="2"/>'
            )
            lbl = f"{val:.1f}" if val < 100 else f"{val:.0f}"
            lines.append(
                f'<text x="{bx + (bar_w-2)/2:.1f}" y="{by-4:.1f}" text-anchor="middle" '
                f'font-size="10" fill="#1e293b">{lbl}</text>'
            )
        cx = ml + (ci + 0.5) * group_w
        lines.append(f'<text x="{cx:.1f}" y="{mt+ph+20}" text-anchor="middle" font-size="11.5" fill="#1e293b">{cat}</text>')

    lines.append("</svg>")
    with open(filename, "w", encoding="utf-8") as fh:
        fh.write("\n".join(lines))


def main():
    os.makedirs("docs/charts", exist_ok=True)
    rec = _load_records()

    # 1. E1 Concurrency Latency (Mean and p95)
    clients = ["100", "500", "1000", "2000"]
    grouped_bar_chart(
        "docs/charts/e1_concurrency_latency.svg",
        "E1: Exam Flow Latency (Threaded vs Asyncio, 100-2000 Clients)",
        [f"{c} clients" for c in clients],
        [
            {
                "name": "Threaded Mean (ms)",
                "color": "#94a3b8",
                "values": [rec[f"E1_threaded_exam_{c}"]["overall_latency"]["mean_ms"] for c in clients],
            },
            {
                "name": "Async Mean (ms)",
                "color": "#38bdf8",
                "values": [rec[f"E1_async_exam_{c}"]["overall_latency"]["mean_ms"] for c in clients],
            },
            {
                "name": "Threaded p95 (ms)",
                "color": "#f97316",
                "values": [rec[f"E1_threaded_exam_{c}"]["overall_latency"]["p95_ms"] for c in clients],
            },
            {
                "name": "Async p95 (ms)",
                "color": "#2563eb",
                "values": [rec[f"E1_async_exam_{c}"]["overall_latency"]["p95_ms"] for c in clients],
            },
        ],
        "Latency (ms)",
    )

    # 2. E1 Resource Usage (RSS MB and Threads)
    grouped_bar_chart(
        "docs/charts/e1_resource_usage.svg",
        "E1: Peak Server Memory RSS (MB) and OS Thread Count",
        [f"{c} clients" for c in clients],
        [
            {
                "name": "Threaded RSS (MB)",
                "color": "#ef4444",
                "values": [rec[f"E1_threaded_exam_{c}"]["server_resources"]["rss_max_mb"] for c in clients],
            },
            {
                "name": "Async RSS (MB)",
                "color": "#10b981",
                "values": [rec[f"E1_async_exam_{c}"]["server_resources"]["rss_max_mb"] for c in clients],
            },
            {
                "name": "Threaded OS Threads",
                "color": "#f59e0b",
                "values": [rec[f"E1_threaded_exam_{c}"]["server_resources"]["threads_max"] for c in clients],
            },
            {
                "name": "Async OS Threads",
                "color": "#059669",
                "values": [rec[f"E1_async_exam_{c}"]["server_resources"]["threads_max"] for c in clients],
            },
        ],
        "MB / Thread Count",
    )

    # 3. E2 & E3 Bursts (2000-client Login and Submit Bursts)
    grouped_bar_chart(
        "docs/charts/e2_e3_bursts.svg",
        "E2 & E3: 2,000-Client Login and Submission Bursts (p95 Latency)",
        ["Login 0s (Async)", "Login 10s (Async)", "Login 10s (Thread)", "Login 60s (Async)", "Submit 0s (Async)", "Submit 0s (Thread)"],
        [
            {
                "name": "Measured p95 Latency (ms)",
                "color": "#2563eb",
                "values": [
                    rec["E2_async_login_burst_0s"]["overall_latency"]["p95_ms"],
                    rec["E2_async_login_burst_10s"]["overall_latency"]["p95_ms"],
                    rec["E2_threaded_login_burst_10s"]["overall_latency"]["p95_ms"],
                    rec["E2_async_login_burst_60s"]["overall_latency"]["p95_ms"],
                    rec["E3b_async_submit_burst_0s"]["per_operation"]["SUBMIT"]["p95_ms"],
                    rec["E3b_threaded_submit_burst_0s"]["per_operation"]["SUBMIT"]["p95_ms"],
                ],
            },
            {
                "name": "Total Burst Elapsed (ms)",
                "color": "#14b8a6",
                "values": [
                    rec["E2_async_login_burst_0s"]["total_elapsed_s"] * 1000.0,
                    rec["E2_async_login_burst_10s"]["total_elapsed_s"] * 1000.0,
                    rec["E2_threaded_login_burst_10s"]["total_elapsed_s"] * 1000.0,
                    rec["E2_async_login_burst_60s"]["total_elapsed_s"] * 1000.0,
                    rec["E3b_async_submit_burst_0s"]["submit_burst_wall_s"] * 1000.0,
                    rec["E3b_threaded_submit_burst_0s"]["submit_burst_wall_s"] * 1000.0,
                ],
            },
        ],
        "Milliseconds (ms)",
        threshold={"value": 2000.0, "label": "Login p95 Target (2000 ms)"},
    )

    # 4. E6 & E8 Transport & Network Profiles
    grouped_bar_chart(
        "docs/charts/e6_e8_transport.svg",
        "E6 Network Profiles & E8 TCP_NODELAY Latency Comparison (100 Clients)",
        ["Campus (Proxy)", "Hostel (Proxy)", "Mobile (Proxy)", "NODELAY=1", "NODELAY=0"],
        [
            {
                "name": "Mean Latency (ms)",
                "color": "#6366f1",
                "values": [
                    rec["E6_network_campus"]["overall_latency"]["mean_ms"],
                    rec["E6_network_hostel"]["overall_latency"]["mean_ms"],
                    rec["E6_network_mobile"]["overall_latency"]["mean_ms"],
                    rec["E8_tcp_nodelay_on"]["overall_latency"]["mean_ms"],
                    rec["E8_tcp_nodelay_off"]["overall_latency"]["mean_ms"],
                ],
            },
            {
                "name": "p95 Latency (ms)",
                "color": "#ec4899",
                "values": [
                    rec["E6_network_campus"]["overall_latency"]["p95_ms"],
                    rec["E6_network_hostel"]["overall_latency"]["p95_ms"],
                    rec["E6_network_mobile"]["overall_latency"]["p95_ms"],
                    rec["E8_tcp_nodelay_on"]["overall_latency"]["p95_ms"],
                    rec["E8_tcp_nodelay_off"]["overall_latency"]["p95_ms"],
                ],
            },
        ],
        "Latency (ms)",
    )
    print("Generated 4 SVG charts in docs/charts/")


if __name__ == "__main__":
    main()
