"""
Fill the report template with the real figures and screenshots from your run.

The report template contains placeholders such as
    [[FIG:fig07_churn_rate_by_category]]   -> figures/fig07_churn_rate_by_category.png (saved by the notebook)
    [[SHOT:prefect_runs_list]]             -> screenshots/prefect_runs_list.png (your screenshot)
    [[VAL:churn_rate]]                     -> value from figures/key_results.json (saved by the notebook)

Every placeholder whose image/value exists is filled in; the rest are left
untouched so you can see what is still missing.

Usage
    pip install python-docx pillow
    python fill_report.py GroupXX_Assignment1_Report.docx --figures figures \
        --screenshots screenshots -o GroupXX.docx
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path

from docx import Document
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.oxml.ns import qn
from docx.shared import Inches
from PIL import Image

TOKEN = re.compile(r"\[\[(FIG|SHOT):([A-Za-z0-9_\-]+)\]\]")
VALUE = re.compile(r"\[\[VAL:([A-Za-z0-9_\-]+)\]\]")
EXTENSIONS = (".png", ".jpg", ".jpeg")
MAX_WIDTH_IN, MAX_HEIGHT_IN = 6.2, 7.8


def all_paragraphs(doc):
    yield from doc.paragraphs
    for table in doc.tables:
        for row in table.rows:
            for cell in row.cells:
                yield from cell.paragraphs


def find_image(folder: Path, key: str) -> Path | None:
    if not folder.is_dir():
        return None
    for ext in EXTENSIONS:
        exact = folder / f"{key}{ext}"
        if exact.exists():
            return exact
    matches = sorted(p for p in folder.iterdir() if p.suffix.lower() in EXTENSIONS and p.stem.startswith(key))
    return matches[0] if matches else None


def picture_width(path: Path) -> Inches:
    with Image.open(path) as im:
        w, h = im.size
        dpi = float((im.info.get("dpi") or (110, 110))[0]) or 110.0
    native = w / dpi  # never stretch a small chart beyond its natural size
    return Inches(min(MAX_WIDTH_IN, MAX_HEIGHT_IN * w / h, max(native, 3.0)))


def replace_with_picture(paragraph, path: Path) -> None:
    for run in list(paragraph.runs):
        run._element.getparent().remove(run._element)
    ppr = paragraph._p.pPr
    if ppr is not None:  # drop the placeholder's border / shading
        for tag in ("w:pBdr", "w:shd"):
            el = ppr.find(qn(tag))
            if el is not None:
                ppr.remove(el)
    paragraph.alignment = WD_ALIGN_PARAGRAPH.CENTER
    paragraph.paragraph_format.line_spacing = 1.0  # a fixed line height would clip the picture
    paragraph.add_run().add_picture(str(path), width=picture_width(path))


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("template")
    ap.add_argument("--figures", default="figures")
    ap.add_argument("--screenshots", default="screenshots")
    ap.add_argument("--values", default=None, help="key_results.json (default: <figures>/key_results.json)")
    ap.add_argument("-o", "--output", default=None)
    args = ap.parse_args()

    doc = Document(args.template)
    folders = {"FIG": Path(args.figures), "SHOT": Path(args.screenshots)}
    values_path = Path(args.values) if args.values else Path(args.figures) / "key_results.json"
    values = json.loads(values_path.read_text()) if values_path.exists() else {}
    filled, missing = [], []
    for paragraph in list(all_paragraphs(doc)):
        for run in paragraph.runs:  # [[VAL:key]] tokens are written as separate runs
            for key in VALUE.findall(run.text):
                if key in values:
                    run.text = run.text.replace(f"[[VAL:{key}]]", str(values[key]))
                    filled.append(key)
                else:
                    missing.append(f"VAL:{key}")
        match = TOKEN.search(paragraph.text)
        if not match:
            continue
        kind, key = match.groups()
        image = find_image(folders[kind], key)
        if image:
            replace_with_picture(paragraph, image)
            filled.append(key)
        else:
            missing.append(f"{kind}:{key}")

    out = Path(args.output or Path(args.template).with_name(Path(args.template).stem + "_filled.docx"))
    doc.save(out)
    print(f"Filled {len(filled)} placeholders -> {out}")
    if missing:
        print(f"{len(missing)} placeholders still need input:")
        for m in missing:
            kind, key = m.split(":", 1)
            if kind == "VAL":
                print(f"   - value '{key}' (run notebook section 1.4.9 to create key_results.json)")
            else:
                folder = "figures" if kind == "FIG" else "screenshots"
                print(f"   - {key}.png  (put it in {folder}/)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
