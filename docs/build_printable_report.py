"""Convert docs/REPORT.md (with inline SVG charts) into a print-ready docs/REPORT.html."""

import html
import os
import re


def md_to_html(md_text, base_dir):
    lines = md_text.splitlines()
    out = []
    in_code = False
    code_lang = ""
    code_buf = []
    in_table = False
    in_list = False

    def flush_list():
        nonlocal in_list
        if in_list:
            out.append("</ul>")
            in_list = False

    def flush_table():
        nonlocal in_table
        if in_table:
            out.append("</tbody></table>")
            in_table = False

    def inline_fmt(s):
        s = html.escape(s)
        s = re.sub(r"`([^`]+)`", r"<code>\1</code>", s)
        s = re.sub(r"\*\*([^*]+)\*\*", r"<strong>\1</strong>", s)
        s = re.sub(r"\*([^*]+)\*", r"<em>\1</em>", s)
        return s

    for line in lines:
        if line.startswith("```"):
            flush_list()
            flush_table()
            if not in_code:
                in_code = True
                code_lang = line[3:].strip()
                code_buf = []
            else:
                if code_lang == "mermaid":
                    out.append('<pre class="mermaid">' + html.escape("\n".join(code_buf)) + "</pre>")
                else:
                    out.append("<pre><code>" + html.escape("\n".join(code_buf)) + "</code></pre>")
                in_code = False
            continue

        if in_code:
            code_buf.append(line)
            continue

        stripped = line.strip()
        if not stripped:
            flush_list()
            flush_table()
            continue

        # Embedded SVG image: ![alt](path)
        m_img = re.match(r"^!\[([^\]]*)\]\(([^)]+)\)$", stripped)
        if m_img:
            flush_list()
            flush_table()
            alt, rel = m_img.group(1), m_img.group(2)
            svg_path = os.path.join(base_dir, rel)
            if os.path.exists(svg_path) and svg_path.endswith(".svg"):
                with open(svg_path, "r", encoding="utf-8") as sf:
                    out.append(f'<figure class="chart">{sf.read()}<figcaption>{html.escape(alt)}</figcaption></figure>')
            else:
                out.append(f'<p><img src="{html.escape(rel)}" alt="{html.escape(alt)}"></p>')
            continue

        # Headings
        m_h = re.match(r"^(#{1,4})\s+(.*)$", stripped)
        if m_h:
            flush_list()
            flush_table()
            lvl = len(m_h.group(1))
            out.append(f"<h{lvl}>{inline_fmt(m_h.group(2))}</h{lvl}>")
            continue

        if stripped == "---":
            flush_list()
            flush_table()
            out.append("<hr>")
            continue

        # Tables
        if stripped.startswith("|") and stripped.endswith("|"):
            flush_list()
            cells = [c.strip() for c in stripped.strip("|").split("|")]
            if all(re.match(r"^:?-{2,}:?$", c) for c in cells):
                continue
            if not in_table:
                out.append("<table><thead><tr>" + "".join(f"<th>{inline_fmt(c)}</th>" for c in cells) + "</tr></thead><tbody>")
                in_table = True
            else:
                out.append("<tr>" + "".join(f"<td>{inline_fmt(c)}</td>" for c in cells) + "</tr>")
            continue
        else:
            flush_table()

        # Bullet lists
        if stripped.startswith("- ") or re.match(r"^\d+\.\s+", stripped):
            if not in_list:
                out.append("<ul>")
                in_list = True
            item_txt = re.sub(r"^(-\s+|\d+\.\s+)", "", stripped)
            out.append(f"<li>{inline_fmt(item_txt)}</li>")
            continue
        else:
            flush_list()

        out.append(f"<p>{inline_fmt(stripped)}</p>")

    flush_list()
    flush_table()
    return "\n".join(out)


def main():
    base_dir = "docs"
    md_path = os.path.join(base_dir, "REPORT.md")
    html_path = os.path.join(base_dir, "REPORT.html")
    with open(md_path, "r", encoding="utf-8") as fh:
        body = md_to_html(fh.read(), base_dir)

    page = f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>Online Exam Server - Technical Report</title>
<style>
  body {{ font-family: "Segoe UI", Arial, sans-serif; color: #1e293b; max-width: 920px; margin: 32px auto; padding: 0 24px; line-height: 1.55; font-size: 13.5px; }}
  h1 {{ font-size: 22px; color: #0f172a; border-bottom: 2px solid #2563eb; padding-bottom: 8px; }}
  h2 {{ font-size: 17px; color: #1e40af; margin-top: 26px; border-bottom: 1px solid #cbd5e1; padding-bottom: 4px; page-break-after: avoid; }}
  h3 {{ font-size: 14.5px; color: #0f172a; margin-top: 16px; }}
  table {{ border-collapse: collapse; width: 100%; margin: 14px 0; font-size: 12px; page-break-inside: avoid; }}
  th, td {{ border: 1px solid #cbd5e1; padding: 6px 8px; text-align: left; }}
  th {{ background: #f1f5f9; font-weight: 600; }}
  code {{ background: #f1f5f9; padding: 1px 4px; border-radius: 3px; font-family: Consolas, monospace; font-size: 12px; }}
  pre {{ background: #0f172a; color: #f8fafc; padding: 12px; border-radius: 6px; overflow-x: auto; font-size: 11.5px; }}
  pre code {{ background: transparent; color: inherit; padding: 0; }}
  pre.mermaid {{ background: #f8fafc; color: #0f172a; border: 1px solid #cbd5e1; }}
  figure.chart {{ margin: 18px 0; text-align: center; page-break-inside: avoid; }}
  figure.chart svg {{ max-width: 100%; height: auto; }}
  figcaption {{ font-size: 12px; color: #475569; margin-top: 4px; }}
  @media print {{ body {{ margin: 0; max-width: none; }} }}
</style>
</head>
<body>
{body}
</body>
</html>"""
    with open(html_path, "w", encoding="utf-8") as fh:
        fh.write(page)
    print(f"Generated printable HTML report: {html_path}")


if __name__ == "__main__":
    main()
