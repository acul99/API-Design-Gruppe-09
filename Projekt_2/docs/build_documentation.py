"""Build the local technical report from the maintained Markdown documentation.

Optional authoring dependency: reportlab (not needed to run the gRPC system).
Run: python docs/build_documentation.py
"""
from html import escape
from pathlib import Path
import re
import textwrap

from reportlab.lib import colors
from reportlab.lib.enums import TA_LEFT
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
from reportlab.lib.units import mm
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont
from reportlab.platypus import (
    SimpleDocTemplate, Paragraph, Spacer, PageBreak, Preformatted, Table, TableStyle,
)

ROOT = Path(__file__).resolve().parent


def inline(value):
    value = escape(value)
    value = re.sub(r"`([^`]+)`", r'<font name="Courier">\1</font>', value)
    value = re.sub(r"\*\*([^*]+)\*\*", r"<b>\1</b>", value)
    return value


def build():
    # Embed local fonts so the PDF stays readable without viewer substitutions.
    font_dir = Path("C:/Windows/Fonts")
    if all((font_dir / name).exists() for name in ("segoeui.ttf", "segoeuib.ttf", "consola.ttf")):
        for alias, filename in (("Helvetica", "segoeui.ttf"),
                                ("Helvetica-Bold", "segoeuib.ttf"), ("Courier", "consola.ttf")):
            pdfmetrics.registerFont(TTFont(alias, str(font_dir / filename)))
    styles = getSampleStyleSheet()
    styles.add(ParagraphStyle("ReportTitle", fontName="Helvetica-Bold", fontSize=23,
                              leading=28, textColor=colors.HexColor("#173447"), spaceAfter=14))
    styles.add(ParagraphStyle("Section", fontName="Helvetica-Bold", fontSize=14,
                              leading=18, spaceBefore=15, spaceAfter=7, keepWithNext=True,
                              textColor=colors.HexColor("#173447")))
    styles.add(ParagraphStyle("Subsection", parent=styles["Section"], fontSize=11, leading=15))
    styles.add(ParagraphStyle("Copy", fontName="Helvetica", fontSize=9.5,
                              leading=14, spaceAfter=8, alignment=TA_LEFT))
    styles.add(ParagraphStyle("Cell", parent=styles["Copy"], fontSize=8, leading=11, spaceAfter=0))
    styles.add(ParagraphStyle("CodeBlock", fontName="Courier", fontSize=8,
                              leading=11, spaceBefore=5, spaceAfter=9,
                              leftIndent=8, backColor=colors.HexColor("#f0f3f5")))
    story = [Paragraph("Verteiltes Lademanagement", styles["ReportTitle"]),
             Paragraph("Bonusaufgabe 2 - Gruppe 09", styles["Section"]),
             Paragraph("Technische Projektdokumentation<br/>Python, gRPC und Protocol Buffers<br/>Stand: 26. November 2026", styles["Copy"]),
             Spacer(1, 8 * mm),
             Paragraph("Vier Dienste mit nachvollziehbaren API-Verträgen", styles["Section"]),
             Paragraph("Die Dokumentation erläutert die Implementierung im Ordner Projekt_2, "
                       "begründet ihre Entwurfsentscheidungen und beschreibt reproduzierbare "
                       "Resilienztests. Ein eigener Leitfaden unterstützt den 15-minütigen Gruppenvortrag.", styles["Copy"]),
             Paragraph("Inhalt", styles["Section"]),
             Paragraph("1. Architektur und API-Entscheidungen<br/>"
                       "2. Reproduzierbare Fehlerszenarien<br/>"
                       "3. Vortragsleitfaden mit Zeitplanung", styles["Copy"]),
             Spacer(1, 12 * mm),
             Paragraph("Ausführen und überprüfen", styles["Section"]),
             Preformatted(".venv/Scripts/python.exe demo.py\n.venv/Scripts/python.exe -m unittest discover -s tests -v",
                          styles["CodeBlock"])]

    def paragraph(lines):
        if lines:
            story.append(Paragraph(inline(" ".join(lines)), styles["Copy"]))
            lines.clear()

    for filename in ("ARCHITEKTUR.md", "RESILIENZ.md", "VORTRAG.md"):
        story.append(PageBreak())
        lines = (ROOT / filename).read_text(encoding="utf-8").splitlines()
        pending = []
        index = 0
        while index < len(lines):
            line = lines[index]
            if line.startswith("```"):
                paragraph(pending)
                code = []
                index += 1
                while index < len(lines) and not lines[index].startswith("```"):
                    code.extend(textwrap.wrap(lines[index], width=92, replace_whitespace=False,
                                              drop_whitespace=False) or [""])
                    index += 1
                story.append(Preformatted("\n".join(code), styles["CodeBlock"]))
            elif line.startswith("|"):
                paragraph(pending)
                rows = []
                while index < len(lines) and lines[index].startswith("|"):
                    cells = [cell.strip() for cell in lines[index].strip("|").split("|")]
                    if not all(re.fullmatch(r"[-: ]+", cell) for cell in cells):
                        rows.append([Paragraph(inline(cell), styles["Cell"]) for cell in cells])
                    index += 1
                index -= 1
                widths = [32 * mm, 41 * mm, 97 * mm] if len(rows[0]) == 3 else None
                table = Table(rows, colWidths=widths, repeatRows=1, hAlign="LEFT")
                table.setStyle(TableStyle([
                    ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#e4edf2")),
                    ("VALIGN", (0, 0), (-1, -1), "TOP"),
                    ("LINEBELOW", (0, 0), (-1, 0), 0.5, colors.HexColor("#8aa0af")),
                    ("BOTTOMPADDING", (0, 0), (-1, -1), 6),
                    ("TOPPADDING", (0, 0), (-1, -1), 6),
                ]))
                story.extend([table, Spacer(1, 8)])
            elif line.startswith("#"):
                paragraph(pending)
                level = len(line) - len(line.lstrip("#"))
                style = "ReportTitle" if level == 1 else "Section" if level == 2 else "Subsection"
                story.append(Paragraph(inline(line.lstrip("# ")), styles[style]))
            elif not line.strip():
                paragraph(pending)
            elif re.match(r"\d+\. ", line):
                paragraph(pending)
                story.append(Paragraph(inline(line), styles["Copy"]))
            else:
                pending.append(line)
            index += 1
        paragraph(pending)

    def page_frame(canvas, doc):
        canvas.saveState()
        canvas.setFont("Helvetica", 8)
        canvas.setFillColor(colors.HexColor("#546a77"))
        canvas.drawString(20 * mm, A4[1] - 13 * mm, "Gruppe 09 - API-Design - Bonusaufgabe 2")
        canvas.drawRightString(A4[0] - 20 * mm, 12 * mm, str(doc.page))
        canvas.restoreState()

    target = ROOT / "Projektdokumentation.pdf"
    document = SimpleDocTemplate(str(target), pagesize=A4, rightMargin=20 * mm,
                                 leftMargin=20 * mm, topMargin=23 * mm, bottomMargin=20 * mm,
                                 title="Bonusaufgabe 2 - Verteiltes Lademanagement", author="Gruppe 09")
    document.build(story, onFirstPage=page_frame, onLaterPages=page_frame)
    print(target)


if __name__ == "__main__":
    build()
