"""Nạp toàn văn nội dung báo cáo vào Khung Báo cáo Đồ án Phân tích dữ liệu lớn.docx.

Chạy lặp lại an toàn (idempotent):
- Giữ nguyên trang bìa, cấu trúc section break (sectPr), header/footer và style UIT.
- Nạp đầy đủ: Danh mục từ viết tắt, Tóm tắt, Mở đầu, Chương 1, Chương 2, Chương 3,
  Kết luận & Hướng phát triển và 20 Tài liệu tham khảo chuẩn IEEE.
- Cập nhật Mục lục, Danh mục hình/bảng, kiểm chứng 0 lỗi bookmark và xuất PDF qua Word COM.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import zipfile
from pathlib import Path
import docx
from docx.shared import Pt, Inches, RGBColor
from docx.enum.text import WD_ALIGN_PARAGRAPH, WD_TAB_ALIGNMENT, WD_TAB_LEADER
from docx.enum.table import WD_TABLE_ALIGNMENT
from docx.oxml import OxmlElement
from docx.oxml.ns import qn

BASE_DIR = Path(__file__).resolve().parent
DOCX_PATH = BASE_DIR / "Khung Báo cáo Đồ án Phân tích dữ liệu lớn.docx"
PDF_PATH = BASE_DIR / "Khung Báo cáo Đồ án Phân tích dữ liệu lớn.pdf"
SUBMISSION_REPORT_DIR = BASE_DIR / "Nộp đồ án cuối kỳ - Nhóm 11" / "01 Quyển"
SUBMISSION_DOCX_PATH = SUBMISSION_REPORT_DIR / "Báo cáo Đồ án - Nhóm 11.docx"
SUBMISSION_PDF_PATH = SUBMISSION_REPORT_DIR / "Báo cáo Đồ án - Nhóm 11.pdf"

FIG_1_1 = BASE_DIR / "05_report_slides" / "figures" / "fig_1_1_pipeline_architecture.png"
FIG_2_1 = BASE_DIR / "05_report_slides" / "figures" / "fig_2_1_hang_xanh_gaussian_graph.png"
FIG_3_1 = BASE_DIR / "05_report_slides" / "figures" / "fig_3_1_gigo_and_weather_context.png"
FIG_3_2 = BASE_DIR / "03_benchmarks_similarity" / "figures" / "benchmark_pems_bay_wall_time.png"
FIG_3_3 = BASE_DIR / "03_benchmarks_similarity" / "figures" / "benchmark_pems_bay_peak_ram.png"
FIG_3_4 = BASE_DIR / "03_benchmarks_similarity" / "figures" / "benchmark_pems_bay_speedup.png"
FIG_3_5 = BASE_DIR / "05_report_slides" / "figures" / "fig_3_5_spark_tuning_scaling.png"
FIG_3_6 = BASE_DIR / "05_report_slides" / "figures" / "fig_3_6_knn_lsh_faiss_tradeoff.png"
FIG_3_7 = BASE_DIR / "03_benchmarks_similarity" / "figures" / "knn_lsh_faiss_recall_latency.png"
DASHBOARD_FIGURES = [
    (
        "01_tong_quan.png",
        "Hình 3.8: Giao diện Dashboard trang Tổng quan pipeline và thông số bốn nguồn dữ liệu",
        "Trang Tổng quan (Hình 3.8) trình bày sơ đồ luồng xử lý từ bốn nguồn dữ liệu (METR-LA, PEMS-BAY, OSMnx Hàng Xanh và Open-Meteo) tới hai nhánh đánh giá hiệu năng và tìm kiếm láng giềng gần đúng, kèm bảng tổng hợp nhanh quy mô dữ liệu nạp trực tiếp từ tệp kết quả kiểm tra GIGO.",
    ),
    (
        "02a_gis_hang_xanh.png",
        "Hình 3.9: Giao diện Dashboard bản đồ đồ thị Ngã tư Hàng Xanh trên nền OpenStreetMap",
        "Giao diện bản đồ Hàng Xanh (Hình 3.9) sử dụng Folium trên nền OpenStreetMap để hiển thị 20 nút giao (HX_01–HX_20) và 37 cung đường trong khu vực khảo sát. Các đoạn một chiều được phân biệt bằng nét đứt có mũi tên chỉ hướng, đi kèm bảng đối chiếu thuộc tính nút và cạnh ngay phía dưới bản đồ.",
    ),
    (
        "02b_gis_metr_la.png",
        "Hình 3.10: Giao diện Dashboard phân bố không gian 207 cảm biến METR-LA trên nền OpenStreetMap",
        "Bản đồ phân bố cảm biến METR-LA (Hình 3.10) biểu diễn tọa độ 207 điểm đo tại khu vực Los Angeles theo bốn mức tỷ lệ giá trị 0.0, làm nổi bật 8 cảm biến có tỷ lệ mất tín hiệu từ 15% trở lên bằng màu đỏ để hỗ trợ đối chiếu phân bố lỗi theo không gian.",
    ),
    (
        "02c_gis_thoi_tiet.png",
        "Hình 3.11: Giao diện Dashboard bối cảnh thời tiết Open-Meteo (90 ngày) và vị trí ô lưới khí tượng",
        "Mục thời tiết TP.HCM (Hình 3.11) cung cấp biểu đồ lượng mưa theo ngày và phân bố giờ mưa trong 90 ngày mùa mưa (16/08–13/11/2026), đồng thời đánh dấu vị trí ô lưới khí tượng Open-Meteo tại tọa độ (10,7909; 106,7109) cách tâm Ngã tư Hàng Xanh 1.151 m.",
    ),
    (
        "03_benchmark.png",
        "Hình 3.12: Giao diện Dashboard trang Benchmark Explorer (Pandas và PySpark)",
        "Trang Benchmark Explorer (Hình 3.12) cho phép lọc theo tác vụ và đối chiếu trực tiếp thời gian thực thi, đỉnh bộ nhớ RAM cũng như hệ số tăng tốc giữa Pandas và PySpark từ 1M đến 16,94M dòng theo số liệu của Bảng 3.8.",
    ),
    (
        "04_lsh_ann_stride1_metr_la_tho.png",
        "Hình 3.13: Giao diện Dashboard trang LSH/ANN Explorer trên METR-LA thô (bước trượt 1, 6.275.155 vector)",
        "Trang LSH/ANN Explorer khi chọn tập METR-LA thô ở bước trượt 1 (Hình 3.13) cho phép đối chiếu đường cong Recall@10 theo độ trễ ứng với ba mức efConstruction ∈ {40, 100, 200} của FAISS HNSW đặt cạnh chuẩn Exact KNN.",
    ),
    (
        "05_lsh_ann_stride1_pems_bay_sach.png",
        "Hình 3.14: Giao diện Dashboard trang LSH/ANN Explorer trên PEMS-BAY sạch GIGO (bước trượt 1, 16.929.104 vector)",
        "Chế độ xem trên tập PEMS-BAY sau làm sạch GIGO (Hình 3.14) cập nhật quy mô chỉ mục lên 16.929.104 vector và cho phép so sánh trực quan độ nhạy của efSearch về cả Recall@10 lẫn độ trễ truy vấn dưới 1 ms.",
    ),
    (
        "06_lsh_ann_stride12_pems_bay_tho.png",
        "Hình 3.15: Giao diện Dashboard kết quả tinh chỉnh Spark BRP-LSH trên PEMS-BAY thô (bước trượt 12)",
        "Chế độ bước trượt 12 trên PEMS-BAY thô (Hình 3.15) đặt các tổ hợp tham số Spark BRP-LSH cạnh Exact KNN và FAISS HNSW, đồng thời liệt kê riêng các cấu hình nối theo lô vượt ngưỡng bộ nhớ để người xem dễ theo dõi giới hạn mở rộng của LSH.",
    ),
    (
        "07_lsh_ann_stride12_pems_bay_graph24d.png",
        "Hình 3.16: Giao diện Dashboard đối chứng 6 phương pháp trên PEMS-BAY sạch kết hợp đồ thị 24 chiều (bước trượt 12)",
        "Chế độ xem mở rộng với vector không - thời gian 24 chiều (Hình 3.16) hiển thị đồng thời cả 6 phương pháp (Exact KNN, Spark LSH đơn và nối, FAISS HNSW, IVF-Flat và IVF-PQ), giúp so sánh nhanh giữa dung lượng chỉ mục và mức Recall@10 đạt được.",
    ),
]


def set_cell_borders(cell, color="404040", sz="4"):
    tcPr = cell._tc.get_or_add_tcPr()
    tcBorders = OxmlElement("w:tcBorders")
    for side in ("top", "left", "bottom", "right"):
        b = OxmlElement(f"w:{side}")
        b.set(qn("w:val"), "single")
        b.set(qn("w:sz"), sz)
        b.set(qn("w:space"), "0")
        b.set(qn("w:color"), color)
        tcBorders.append(b)
    tcPr.append(tcBorders)


def set_cell_shading(cell, fill_hex):
    tcPr = cell._tc.get_or_add_tcPr()
    shd = OxmlElement("w:shd")
    shd.set(qn("w:val"), "clear")
    shd.set(qn("w:color"), "auto")
    shd.set(qn("w:fill"), fill_hex)
    tcPr.append(shd)


def set_row_cant_split(row):
    trPr = row._tr.get_or_add_trPr()
    if trPr.find(qn("w:cantSplit")) is None:
        trPr.append(OxmlElement("w:cantSplit"))


def set_row_tbl_header(row):
    trPr = row._tr.get_or_add_trPr()
    if trPr.find(qn("w:tblHeader")) is None:
        trPr.append(OxmlElement("w:tblHeader"))


_MATH_UPRIGHT_WORDS = {
    "map", "reduce", "list", "floor", "exp", "min", "max", "log", "ln",
    "sign", "length", "dist", "Fence", "IQR",
    "stage", "read", "compute", "write", "low", "high", "cand", "exact", "fp32", "HX",
    "khi", "nếu", "ngược", "lại", "hoặc", "không", "liên", "thông", "với", "và",
}

_SUB_SUP_RE = re.compile(r"(_\{[^{}]+\}|\^\{[^{}]+\})")


def append_formatted_runs(
    p,
    text: str,
    font_name: str = "Times New Roman",
    font_size: float = 13,
    bold: bool = False,
    italic: bool = False,
    color_rgb: tuple[int, int, int] | None = None,
    is_equation: bool = False,
):
    """Thêm các run vào đoạn văn, hỗ trợ chỉ số dưới _{...} và chỉ số trên ^{...} chuẩn Word."""
    if not text:
        return

    def _emit_segment(seg: str, sub: bool = False, sup: bool = False):
        if not seg:
            return
        if is_equation:
            tokens = re.findall(r"[A-Za-zÀ-ỹ]+|[^A-Za-zÀ-ỹ]+", seg)
            for tok in tokens:
                r = p.add_run(tok)
                r.font.name = font_name
                r.font.size = Pt(font_size)
                r.bold = bold
                r.font.subscript = sub
                r.font.superscript = sup
                if color_rgb is not None:
                    r.font.color.rgb = RGBColor(*color_rgb)
                is_word = bool(re.fullmatch(r"[A-Za-zÀ-ỹ]+", tok))
                has_vi = bool(re.search(r"[À-ỹ]", tok))
                r.italic = bool(is_word and not has_vi and tok not in _MATH_UPRIGHT_WORDS)
        else:
            r = p.add_run(seg)
            r.font.name = font_name
            r.font.size = Pt(font_size)
            r.bold = bold
            r.italic = italic
            r.font.subscript = sub
            r.font.superscript = sup
            if color_rgb is not None:
                r.font.color.rgb = RGBColor(*color_rgb)

    for part in _SUB_SUP_RE.split(text):
        if not part:
            continue
        if part.startswith("_{") and part.endswith("}"):
            _emit_segment(part[2:-1], sub=True)
        elif part.startswith("^{") and part.endswith("}"):
            _emit_segment(part[2:-1], sup=True)
        else:
            _emit_segment(part)


def clear_paragraph_runs(p):
    for child in list(p._p):
        if child.tag != qn("w:pPr"):
            p._p.remove(child)


def format_cover_pages(doc):
    section_count = 0
    title_counts = {"vi": 0, "en": 0}
    for paragraph in doc.paragraphs:
        if section_count == 2:
            break
        text = paragraph.text.strip()
        if not text and not paragraph._p.xpath(".//w:drawing|.//w:pict|.//w:br|.//w:sectPr"):
            paragraph.paragraph_format.line_spacing = Pt(5)
            paragraph.paragraph_format.space_before = Pt(0)
            paragraph.paragraph_format.space_after = Pt(0)
        elif text:
            paragraph.alignment = WD_ALIGN_PARAGRAPH.CENTER
            paragraph.paragraph_format.first_line_indent = Pt(0)
            paragraph.paragraph_format.left_indent = Pt(0)
            paragraph.paragraph_format.right_indent = Pt(0)
            if paragraph.runs and paragraph.runs[0].text.startswith(" "):
                paragraph.runs[0].text = paragraph.runs[0].text.lstrip(" ")
        if text.startswith("XÂY DỰNG PIPELINE"):
            title_counts["vi"] += 1
            for run in paragraph.runs:
                run.font.size = Pt(15)
            paragraph.paragraph_format.line_spacing = 1.05
        elif text.startswith("Building a Distributed"):
            title_counts["en"] += 1
            for run in paragraph.runs:
                run.font.size = Pt(12)
            paragraph.paragraph_format.line_spacing = 1.05
        elif "26410046" in text and "26410055" in text:
            clear_paragraph_runs(paragraph)
            r = paragraph.add_run(
                "NHÓM 11\n"
                "TRẦN HOÀNG HÔN (26410046) – NGUYỄN DUY KHANG (26410055)\n"
                "PHẠM THÀNH TRUNG (26410141) – VŨ VĂN DUY (26410031)"
            )
            r.font.name = "Times New Roman"
            r.font.size = Pt(13)
            r.bold = True
            paragraph.paragraph_format.line_spacing = 1.15
        elif "TP. HỒ CHÍ MINH,  2026" in text:
            for idx_r in range(len(paragraph.runs)):
                if "  2026" in paragraph.runs[idx_r].text:
                    paragraph.runs[idx_r].text = paragraph.runs[idx_r].text.replace("  2026", " 2026")
                elif idx_r + 1 < len(paragraph.runs) and paragraph.runs[idx_r].text.endswith(" ") and paragraph.runs[idx_r + 1].text.startswith(" "):
                    paragraph.runs[idx_r + 1].text = paragraph.runs[idx_r + 1].text.lstrip(" ")
        if paragraph._p.xpath("./w:pPr/w:sectPr"):
            section_count += 1
    if section_count != 2 or title_counts != {"vi": 2, "en": 2}:
        raise RuntimeError(f"Không xác định được hai trang bìa: {section_count=}, {title_counts=}")


def clear_between(doc, start_idx: int, end_idx: int):
    """Xóa các đoạn/bảng giữa start_idx và end_idx nhưng GIỮ LẠI mọi đoạn mang <w:sectPr>."""
    body = doc.element.body
    start_el = doc.paragraphs[start_idx]._p
    end_el = doc.paragraphs[end_idx]._p
    children = list(body)
    s_pos = children.index(start_el)
    e_pos = children.index(end_el)

    anchor_sect = None
    for el in children[s_pos + 1 : e_pos]:
        tag = el.tag.split("}")[-1]
        if tag == "p" and "sectPr" in el.xml:
            # Giữ nguyên đoạn chứa sectPr, xóa nội dung text nếu có
            for c in list(el):
                if c.tag != qn("w:pPr"):
                    el.remove(c)
            anchor_sect = el
        else:
            body.remove(el)
    return anchor_sect if anchor_sect is not None else end_el


def clear_after(doc, start_idx: int):
    """Xóa mọi phần tử sau start_idx (trừ sectPr cuối tài liệu)."""
    body = doc.element.body
    start_el = doc.paragraphs[start_idx]._p
    children = list(body)
    s_pos = children.index(start_el)
    for el in children[s_pos + 1 :]:
        tag = el.tag.split("}")[-1]
        if tag == "sectPr":
            continue
        body.remove(el)


class SectionBuilder:
    def __init__(self, doc: docx.Document, anchor_el=None):
        self.doc = doc
        self.anchor_el = anchor_el

    def _place(self, el):
        if self.anchor_el is not None:
            self.anchor_el.addprevious(el)

    def add_p(
        self,
        text: str = "",
        style: str = "Normal",
        space_before: float = 3,
        space_after: float = 4,
        bold: bool = False,
        italic: bool = False,
        align=WD_ALIGN_PARAGRAPH.JUSTIFY,
        font_size: float = 13,
        color_rgb: tuple[int, int, int] | None = None,
        line_spacing: float = 1.2,
        first_line_indent_pt: float | None = None,
        keep_with_next: bool = False,
    ):
        p = self.doc.add_paragraph(style=style)
        self._place(p._p)
        p.paragraph_format.space_before = Pt(space_before)
        p.paragraph_format.space_after = Pt(space_after)
        p.paragraph_format.line_spacing = line_spacing
        if align is not None:
            p.alignment = align
        if first_line_indent_pt is not None:
            p.paragraph_format.first_line_indent = Pt(first_line_indent_pt)
        elif align == WD_ALIGN_PARAGRAPH.CENTER or bold:
            p.paragraph_format.first_line_indent = Pt(0)
        if keep_with_next or (bold and bool(text) and len(text) <= 100):
            p.paragraph_format.keep_with_next = True
        if text:
            append_formatted_runs(
                p,
                text,
                font_name="Times New Roman",
                font_size=font_size,
                bold=bold,
                italic=italic,
                color_rgb=color_rgb,
                is_equation=False,
            )
        return p

    def add_heading(self, text: str, level: int):
        heading_style = next(style for style in self.doc.styles if style.style_id == f"Heading{level}")
        p = self.doc.add_paragraph(style=heading_style)
        self._place(p._p)
        p.paragraph_format.space_before = Pt(10 if level == 2 else 6)
        p.paragraph_format.space_after = Pt(4)
        p.paragraph_format.line_spacing = 1.15
        p.paragraph_format.keep_with_next = True
        r = p.add_run(text)
        r.font.name = "Times New Roman"
        r.font.size = Pt(14 if level == 2 else 13)
        r.bold = True
        return p

    def add_bullet(
        self,
        prefix: str,
        text: str,
        indent_level: int = 1,
        bold_prefix: bool = False,
        italic_prefix: bool = False,
        marker: str = "- ",
    ):
        p = self.doc.add_paragraph(style="Normal")
        self._place(p._p)
        p.paragraph_format.left_indent = Inches(0.28 * indent_level)
        p.paragraph_format.first_line_indent = Inches(-0.16)
        p.paragraph_format.space_before = Pt(1.5)
        p.paragraph_format.space_after = Pt(2.5)
        p.paragraph_format.line_spacing = 1.15
        p.alignment = WD_ALIGN_PARAGRAPH.JUSTIFY

        rb = p.add_run(marker)
        rb.font.name = "Times New Roman"
        rb.font.size = Pt(13)

        if prefix:
            rp = p.add_run(prefix + ": ")
            rp.font.name = "Times New Roman"
            rp.font.size = Pt(13)
            rp.bold = bold_prefix
            rp.italic = italic_prefix

        append_formatted_runs(
            p,
            text,
            font_name="Times New Roman",
            font_size=13,
            bold=False,
            italic=False,
            is_equation=False,
        )
        return p

    def add_equation(self, eq_text: str, eq_num: str | None = None):
        p = self.doc.add_paragraph(style="Normal")
        self._place(p._p)
        p.paragraph_format.first_line_indent = Pt(0)
        p.paragraph_format.left_indent = Pt(0)
        p.paragraph_format.right_indent = Pt(0)
        p.paragraph_format.space_before = Pt(5)
        p.paragraph_format.space_after = Pt(5)
        p.paragraph_format.line_spacing = 1.15

        if eq_num:
            p.alignment = WD_ALIGN_PARAGRAPH.LEFT
            p.paragraph_format.tab_stops.add_tab_stop(Inches(2.85), WD_TAB_ALIGNMENT.CENTER)
            p.paragraph_format.tab_stops.add_tab_stop(Inches(6.05), WD_TAB_ALIGNMENT.RIGHT)
            p.add_run("\t")
            append_formatted_runs(
                p,
                eq_text,
                font_name="Cambria Math",
                font_size=11.5,
                is_equation=True,
            )
            rn = p.add_run(f"\t{eq_num}")
            rn.font.name = "Times New Roman"
            rn.font.size = Pt(12)
        else:
            p.alignment = WD_ALIGN_PARAGRAPH.CENTER
            append_formatted_runs(
                p,
                eq_text,
                font_name="Cambria Math",
                font_size=12,
                is_equation=True,
            )
        return p

    def add_code_block(self, code_text: str):
        p = self.doc.add_paragraph(style="Normal")
        self._place(p._p)
        p.alignment = WD_ALIGN_PARAGRAPH.LEFT
        p.paragraph_format.first_line_indent = Pt(0)
        p.paragraph_format.left_indent = Inches(0.20)
        p.paragraph_format.right_indent = Pt(0)
        p.paragraph_format.space_before = Pt(4)
        p.paragraph_format.space_after = Pt(4)
        p.paragraph_format.line_spacing = 1.1
        r = p.add_run(code_text)
        r.font.name = "Consolas"
        r.font.size = Pt(9.5)
        return p

    def add_figure(self, img_path: Path, caption_text: str, width_in: float = 5.9):
        width_in = min(width_in, 5.95)
        if img_path.exists():
            p_img = self.doc.add_paragraph(style="Normal")
            self._place(p_img._p)
            p_img.alignment = WD_ALIGN_PARAGRAPH.CENTER
            p_img.paragraph_format.first_line_indent = Pt(0)
            p_img.paragraph_format.left_indent = Pt(0)
            p_img.paragraph_format.right_indent = Pt(0)
            p_img.paragraph_format.space_before = Pt(6)
            p_img.paragraph_format.space_after = Pt(2)
            p_img.paragraph_format.keep_with_next = True
            run = p_img.add_run()
            run.add_picture(str(img_path), width=Inches(width_in))
        p_cap = self.doc.add_paragraph(style="Caption")
        self._place(p_cap._p)
        p_cap.alignment = WD_ALIGN_PARAGRAPH.CENTER
        p_cap.paragraph_format.first_line_indent = Pt(0)
        p_cap.paragraph_format.left_indent = Pt(0)
        p_cap.paragraph_format.right_indent = Pt(0)
        p_cap.paragraph_format.space_before = Pt(2)
        p_cap.paragraph_format.space_after = Pt(6)
        append_formatted_runs(
            p_cap,
            caption_text,
            font_name="Times New Roman",
            font_size=11.5,
            bold=True,
            italic=True,
        )
        return p_cap

    def _infer_col_aligns(self, headers: list[str], rows: list[list[str]]) -> list:
        aligns = [WD_ALIGN_PARAGRAPH.LEFT]
        for c_idx in range(1, len(headers)):
            col_vals = [row[c_idx].strip() for row in rows if c_idx < len(row)]
            max_len = max((len(v) for v in col_vals), default=0)
            has_long_prose = any(
                ("; " in v or ". " in v or len(v.split()) > 5) for v in col_vals
            )
            if max_len <= 24 and not has_long_prose:
                aligns.append(WD_ALIGN_PARAGRAPH.CENTER)
            else:
                aligns.append(WD_ALIGN_PARAGRAPH.LEFT)
        return aligns

    def _populate_table_cells(
        self,
        tbl,
        headers: list[str],
        rows: list[list[str]],
        col_widths: list[float],
        font_pt: float,
        col_aligns: list,
    ):
        all_rows = [headers] + rows
        for r_idx, row_vals in enumerate(all_rows):
            row = tbl.rows[r_idx]
            set_row_cant_split(row)
            if r_idx == 0:
                set_row_tbl_header(row)
            for c_idx, val in enumerate(row_vals):
                cell = row.cells[c_idx]
                cell.text = ""
                set_cell_borders(cell)
                if r_idx == 0:
                    set_cell_shading(cell, "E6E6E6")
                p = cell.paragraphs[0]
                p.paragraph_format.space_before = Pt(2)
                p.paragraph_format.space_after = Pt(2)
                p.paragraph_format.line_spacing = 1.05
                p.paragraph_format.first_line_indent = Pt(0)
                p.paragraph_format.left_indent = Pt(0)
                p.paragraph_format.right_indent = Pt(0)
                p.alignment = WD_ALIGN_PARAGRAPH.CENTER if r_idx == 0 else col_aligns[c_idx]
                append_formatted_runs(
                    p,
                    val,
                    font_name="Times New Roman",
                    font_size=font_pt,
                    bold=(r_idx == 0),
                )
                cell.width = Inches(col_widths[c_idx])

    def add_table(
        self,
        caption_text: str,
        headers: list[str],
        rows: list[list[str]],
        col_widths: list[float],
        font_pt: float = 9.5,
        col_aligns: list | None = None,
    ):
        p_cap = self.doc.add_paragraph(style="Caption")
        self._place(p_cap._p)
        p_cap.alignment = WD_ALIGN_PARAGRAPH.CENTER
        p_cap.paragraph_format.first_line_indent = Pt(0)
        p_cap.paragraph_format.left_indent = Pt(0)
        p_cap.paragraph_format.right_indent = Pt(0)
        p_cap.paragraph_format.space_before = Pt(6)
        p_cap.paragraph_format.space_after = Pt(3)
        p_cap.paragraph_format.keep_with_next = True
        append_formatted_runs(
            p_cap,
            caption_text,
            font_name="Times New Roman",
            font_size=11.5,
            bold=True,
            italic=True,
        )

        tbl = self.doc.add_table(rows=len(rows) + 1, cols=len(headers))
        self._place(tbl._tbl)
        tbl.alignment = WD_TABLE_ALIGNMENT.CENTER

        aligns = col_aligns if col_aligns is not None else self._infer_col_aligns(headers, rows)
        self._populate_table_cells(tbl, headers, rows, col_widths, font_pt, aligns)
        self.add_p("", space_before=0, space_after=4, first_line_indent_pt=0)
        return tbl

    def add_matrix_table(
        self,
        headers: list[str],
        rows: list[list[str]],
        col_widths: list[float],
        font_pt: float = 9.5,
    ):
        tbl = self.doc.add_table(rows=len(rows) + 1, cols=len(headers))
        self._place(tbl._tbl)
        tbl.alignment = WD_TABLE_ALIGNMENT.CENTER
        aligns = [WD_ALIGN_PARAGRAPH.CENTER] * len(headers)
        self._populate_table_cells(tbl, headers, rows, col_widths, font_pt, aligns)
        for r_idx in range(1, len(rows) + 1):
            for run in tbl.rows[r_idx].cells[0].paragraphs[0].runs:
                run.bold = True
        self.add_p("", space_before=0, space_after=4, first_line_indent_pt=0)
        return tbl


def verify_docx_toc_integrity(docx_path: Path) -> dict[str, int]:
    """Kiểm chứng XML của file DOCX không còn lỗi bookmark/trường tham chiếu trong Mục lục."""
    with zipfile.ZipFile(docx_path, "r") as zf:
        xml_data = zf.read("word/document.xml").decode("utf-8", errors="replace")

    bookmark_errors = xml_data.count("Error! Bookmark not defined")
    ref_errors = xml_data.count("Reference source not found")
    toc_name = r"(_Toc\d+|__RefHeading___Toc\d+_\d+)"
    defined_toc = set(re.findall(r'w:name="' + toc_name + '"', xml_data))
    referenced_toc = set(re.findall(r"PAGEREF\s+" + toc_name, xml_data))
    referenced_toc.update(re.findall(r'w:anchor="' + toc_name + '"', xml_data))
    missing_toc = referenced_toc - defined_toc

    stats = {
        "bookmark_errors": bookmark_errors,
        "ref_errors": ref_errors,
        "defined_toc_bookmarks": len(defined_toc),
        "referenced_toc_bookmarks": len(referenced_toc),
        "missing_toc_bookmarks": len(missing_toc),
    }
    if bookmark_errors > 0 or ref_errors > 0 or len(missing_toc) > 0:
        raise RuntimeError(
            f"Phát hiện lỗi Mục lục/Bookmark trong {docx_path.name}: {stats}"
        )
    return stats


def sync_to_submission() -> None:
    """Đồng bộ DOCX và PDF vừa sinh sang thư mục gói nộp của Nhóm 11."""
    if not SUBMISSION_REPORT_DIR.is_dir():
        return

    def _sha256(path: Path) -> str:
        return hashlib.sha256(path.read_bytes()).hexdigest()

    synced: list[str] = []
    if DOCX_PATH.is_file():
        shutil.copy2(DOCX_PATH, SUBMISSION_DOCX_PATH)
        if _sha256(DOCX_PATH) != _sha256(SUBMISSION_DOCX_PATH):
            raise RuntimeError("Đồng bộ DOCX thất bại: SHA-256 không khớp.")
        synced.append(SUBMISSION_DOCX_PATH.name)
    if PDF_PATH.is_file():
        shutil.copy2(PDF_PATH, SUBMISSION_PDF_PATH)
        if _sha256(PDF_PATH) != _sha256(SUBMISSION_PDF_PATH):
            raise RuntimeError("Đồng bộ PDF thất bại: SHA-256 không khớp.")
        synced.append(SUBMISSION_PDF_PATH.name)
    if synced:
        print("SYNCED TO SUBMISSION:", ", ".join(synced))


def find_idx(doc, predicate):
    for i, p in enumerate(doc.paragraphs):
        if predicate(p):
            return i
    raise RuntimeError("Không tìm thấy mốc đoạn văn mong muốn trong file Word.")


def update_lists_with_pages(docx_path: Path, fig_entries: list[tuple[str, int]], tbl_entries: list[tuple[str, int]]):
    doc2 = docx.Document(str(docx_path))
    idx_fig_title = find_idx(doc2, lambda p: p.text.strip() == "DANH MỤC HÌNH VẼ")
    idx_tbl_title = find_idx(doc2, lambda p: p.text.strip() == "DANH MỤC BẢNG")
    idx_abbr_title = find_idx(doc2, lambda p: p.text.strip() == "DANH MỤC TỪ VIẾT TẮT")

    anchor_abbr_list = clear_between(doc2, idx_tbl_title, idx_abbr_title)
    anchor_tbl_list = clear_between(doc2, idx_fig_title, idx_tbl_title)

    def add_list_rows(builder: SectionBuilder, items: list[tuple[str, int]]):
        for cap_txt, pg in items:
            p = builder.add_p("", style="Normal", space_before=2, space_after=2, align=WD_ALIGN_PARAGRAPH.LEFT, font_size=12.5, line_spacing=1.15)
            p.paragraph_format.tab_stops.add_tab_stop(Inches(6.0), WD_TAB_ALIGNMENT.RIGHT, WD_TAB_LEADER.DOTS)
            r1 = p.add_run(cap_txt)
            r1.font.name = "Times New Roman"
            r1.font.size = Pt(12.5)
            r2 = p.add_run(f"\t{pg}")
            r2.font.name = "Times New Roman"
            r2.font.size = Pt(12.5)

    add_list_rows(SectionBuilder(doc2, anchor_tbl_list), fig_entries)
    add_list_rows(SectionBuilder(doc2, anchor_abbr_list), tbl_entries)
    doc2.save(str(docx_path))

def build_report():
    doc = docx.Document(str(DOCX_PATH))
    doc.core_properties.author = "Nhóm 11"
    doc.core_properties.last_modified_by = "Nhóm 11"
    format_cover_pages(doc)

    # Xác định các mốc cấu trúc chính của file mẫu
    idx_abbr = find_idx(doc, lambda p: p.text.strip() == "DANH MỤC TỪ VIẾT TẮT")
    idx_abs = find_idx(doc, lambda p: p.text.strip() == "TÓM TẮT ĐỒ ÁN")
    idx_intro = find_idx(doc, lambda p: p.text.strip() == "MỞ ĐẦU")
    idx_h1_list = [i for i, p in enumerate(doc.paragraphs) if p.style.name == "Heading 1"]
    if len(idx_h1_list) < 3:
        raise RuntimeError(f"Kỳ vọng 3 Heading 1 cho 3 chương, nhưng thấy {len(idx_h1_list)}")
    idx_c1, idx_c2, idx_c3 = idx_h1_list[0], idx_h1_list[1], idx_h1_list[2]
    idx_concl = find_idx(doc, lambda p: "KẾT LUẬN" in p.text.upper() and p.style.name == "Title")
    idx_refs = find_idx(doc, lambda p: "TÀI LIỆU THAM KHẢO" in p.text.upper() and p.style.name == "Title")

    # Chuẩn hóa tiêu đề 3 chương (bỏ tiền tố trùng lặp và bỏ nhãn template)
    def set_h1_title(idx: int, title: str, page_break_before: bool = False):
        p = doc.paragraphs[idx]
        clear_paragraph_runs(p)
        p.paragraph_format.first_line_indent = Pt(0)
        p.paragraph_format.keep_with_next = True
        if page_break_before:
            p.paragraph_format.page_break_before = True
        r = p.add_run(title)
        r.font.name = "Times New Roman"
        r.font.size = Pt(14)
        r.bold = True

    doc.paragraphs[idx_intro].paragraph_format.page_break_before = False
    doc.paragraphs[idx_intro].paragraph_format.keep_with_next = True
    set_h1_title(idx_c1, "TỔNG QUAN BÀI TOÁN VÀ CÁC CÔNG NGHỆ LIÊN QUAN", page_break_before=True)
    set_h1_title(idx_c2, "PHƯƠNG PHÁP ÁP DỤNG CHO BÀI TOÁN", page_break_before=True)
    set_h1_title(idx_c3, "TRIỂN KHAI HỆ THỐNG, THỰC NGHIỆM VÀ ĐÁNH GIÁ", page_break_before=False)
    doc.paragraphs[idx_concl].paragraph_format.page_break_before = True
    doc.paragraphs[idx_concl].paragraph_format.keep_with_next = True

    # Xóa sạch nội dung cũ ở từng vùng và lấy anchor chèn mới (giữ nguyên sectPr)
    # Lưu ý xóa từ cuối lên đầu để index không bị dịch khi đọc
    clear_after(doc, idx_refs)
    anchor_concl = clear_between(doc, idx_concl, idx_refs)
    anchor_c3 = clear_between(doc, idx_c3, idx_concl)
    anchor_c2 = clear_between(doc, idx_c2, idx_c3)
    anchor_c1 = clear_between(doc, idx_c1, idx_c2)
    anchor_intro = clear_between(doc, idx_intro, idx_c1)
    anchor_abs = clear_between(doc, idx_abs, idx_intro)
    anchor_abbr = clear_between(doc, idx_abbr, idx_abs)

    # ==========================================================================
    # A. DANH MỤC TỪ VIẾT TẮT
    # ==========================================================================
    b_abbr = SectionBuilder(doc, anchor_abbr)
    b_abbr.add_table(
        "Bảng 0.1: Danh mục các thuật ngữ và từ viết tắt sử dụng trong báo cáo",
        ["Từ viết tắt", "Thuật ngữ tiếng Anh đầy đủ", "Giải thích ngắn gọn trong đồ án"],
        [
            ["ADC", "Asymmetric Distance Computation", "Tính khoảng cách bất đối xứng qua bảng tra trên vector nén PQ"],
            ["ANN", "Approximate Nearest Neighbor", "Tìm kiếm láng giềng gần đúng trên không gian nhiều chiều"],
            ["AQE", "Adaptive Query Execution", "Cơ chế tối ưu hóa kế hoạch thực thi động trong Spark 3.x"],
            ["BRP", "Bucketed Random Projection", "Biến thể LSH chiếu ngẫu nhiên theo thùng cho khoảng cách Euclid"],
            ["DAG", "Directed Acyclic Graph", "Đồ thị có hướng không chu trình biểu diễn chuỗi tác vụ Spark"],
            ["DST", "Daylight Saving Time", "Quy ước điều chỉnh giờ mùa hè gây khoảng hở 1 giờ trên PEMS-BAY"],
            ["FAISS", "Facebook AI Similarity Search", "Thư viện lập chỉ mục và tìm kiếm tương đồng vector hiệu năng cao"],
            ["GIGO", "Garbage In, Garbage Out", "Nguyên lý chất lượng đầu ra phụ thuộc trực tiếp vào chất lượng đầu vào"],
            ["GIS", "Geographic Information System", "Hệ thống thông tin địa lý dùng biểu diễn và kiểm tra mạng đường bộ"],
            ["HDFS", "Hadoop Distributed File System", "Hệ thống tệp phân tán lưu trữ theo khối kích thước lớn"],
            ["HNSW", "Hierarchical Navigable Small World", "Cấu trúc đồ thị thế giới nhỏ phân cấp cho truy vấn ANN"],
            ["IQR", "Interquartile Range", "Khoảng tứ phân vị (Q3 − Q1) dùng đánh giá ngoại lai phân bố"],
            ["ITS", "Intelligent Transportation Systems", "Hệ thống Giao thông Thông minh"],
            ["IVF-PQ", "Inverted File with Product Quantization", "Chỉ mục tệp đảo kết hợp nén lượng tử hóa tích tiết kiệm RAM"],
            ["JVM", "Java Virtual Machine", "Máy ảo Java thực thi tầng lõi và Executor của Apache Spark"],
            ["KNN", "K-Nearest Neighbors", "Thuật toán tìm k láng giềng gần nhất"],
            ["LSH", "Locality-Sensitive Hashing", "Băm nhạy cảm vị trí gom các điểm gần nhau vào cùng thùng băm"],
            ["NTZ", "Timestamp Without Time Zone", "Kiểu dấu thời gian không gắn múi giờ (TIMESTAMP_NTZ)"],
            ["OLS", "Ordinary Least Squares", "Phương pháp bình phương tối thiểu thông thường cho hồi quy tuyến tính"],
            ["OOM", "Out-of-Memory", "Lỗi tiến trình cạn kiệt bộ nhớ vật lý hoặc vùng nhớ heap"],
            ["OSMnx", "OpenStreetMap + NetworkX", "Thư viện trích xuất và phân tích đồ thị đường bộ từ OpenStreetMap"],
            ["RDD", "Resilient Distributed Dataset", "Tập dữ liệu phân tán có khả năng phục hồi trong bộ nhớ của Spark"],
            ["RLE", "Run-Length Encoding", "Kỹ thuật nén chuỗi giá trị lặp liên tiếp trong định dạng Parquet"],
            ["RSS", "Resident Set Size", "Bộ nhớ RAM vật lý thực tế tiến trình đang chiếm dụng"],
            ["ST-GNN", "Spatio-Temporal Graph Neural Network", "Mạng nơ-ron đồ thị không - thời gian cho bài toán dự báo giao thông"],
            ["UTM", "Universal Transverse Mercator", "Hệ tọa độ chiếu phẳng theo múi dùng đo khoảng cách bằng mét"],
        ],
        [1.1, 2.5, 2.7],
        font_pt=9.5,
    )

    # ==========================================================================
    # B. TÓM TẮT ĐỒ ÁN
    # ==========================================================================
    b_abs = SectionBuilder(doc, anchor_abs)
    b_abs.add_p(
        "Dữ liệu cảm biến vận tốc trong Hệ thống Giao thông Thông minh (ITS) tích lũy nhanh lên quy mô hàng chục triệu bản ghi, đồng thời chứa tỷ lệ nhiễu mất tín hiệu cao. Điều này đặt ra hai yêu cầu kỹ thuật chính: xử lý, làm sạch chuỗi thời gian quy mô lớn mà không tràn bộ nhớ máy đơn, và truy vấn nhanh các mẫu hình ùn tắc lịch sử tương đồng trong không gian cửa sổ trượt. Đề tài xây dựng pipeline xử lý phân tán bằng Apache Spark (PySpark 3.5) kết hợp lưu trữ cột Apache Parquet nén Snappy và phân vùng theo tháng, tích hợp quy trình kiểm tra, làm sạch GIGO cùng biểu diễn mạng đường bộ dưới dạng đồ thị có hướng trọng số Gaussian G = (V, E, W). Hệ thống được đánh giá thực nghiệm trên hai tầng: so sánh hiệu năng tính toán giữa Pandas và PySpark từ 1M đến 16,94M dòng, và so sánh thuật toán tìm kiếm tương đồng giữa Exact KNN, Spark BRP-LSH và thư viện FAISS."
    )
    b_abs.add_p(
        "Thử nghiệm trên hai tập dữ liệu chuẩn METR-LA (7.094.304 dòng, 207 cảm biến) và PEMS-BAY (16.937.700 dòng, 325 cảm biến) cho thấy lưu trữ Parquet chuẩn hóa lược đồ giảm dung lượng đĩa từ 3,2× đến 7,1×. Quy trình làm sạch GIGO trên PySpark khôi phục 24.254 điểm thiếu ngắn trên METR-LA và 868 điểm trên PEMS-BAY, đồng thời loại bỏ 551.048 và 521 dòng không đủ điều kiện nội suy để đầu ra không còn giá trị vận tốc lỗi. Về hiệu năng hệ thống, PySpark hoàn tất bài toán trung bình trượt 16,94 triệu dòng trong 4,18 giây với 2.185 MiB RAM, trong khi Pandas vượt ngưỡng bộ nhớ cho phép (≥ 3.216,8 MiB)."
    )
    b_abs.add_p(
        "Ở bài toán tìm kiếm láng giềng gần đúng, FAISS HNSW (M = 32, efSearch = 64) đạt độ trễ 0,204 ms trên 6,28 triệu vector METR-LA (Recall@10 = 0,9965, nhanh hơn Exact KNN 113×) và 0,516 ms trên 16,92 triệu vector PEMS-BAY (Recall@10 = 0,9740, nhanh hơn 158×). Song song đó, đồ án trích xuất đồ thị khu vực Ngã tư Hàng Xanh tại TP.HCM (20 nút, 37 cung, σ = 626,83 m) kết hợp dữ liệu khí tượng Open-Meteo trong 90 ngày (2.160 giờ) lên Web Dashboard Streamlit và Folium phục vụ phân tích bối cảnh giao thông đô thị."
    )

    # ==========================================================================
    # C. PHẦN MỞ ĐẦU
    # ==========================================================================
    b0 = SectionBuilder(doc, anchor_intro)
    b0.add_p("1. Bối cảnh và tính cấp thiết của đề tài", bold=True, space_before=4, space_after=3)
    b0.add_p(
        "Quá trình đô thị hóa nhanh tại các đô thị lớn, đặc biệt tại Thành phố Hồ Chí Minh, tạo áp lực lên hạ tầng giao thông đường bộ. Tình trạng ùn tắc kéo dài kéo theo thiệt hại kinh tế và lãng phí nhiên liệu đáng kể. Để hỗ trợ giám sát và điều phối giao thông hiệu quả, các hệ thống ITS triển khai mạng lưới cảm biến vòng từ, camera và thiết bị định vị hành trình nhằm ghi nhận liên tục vận tốc và lưu lượng xe trên các trục đường chính.",
        space_before=2,
        space_after=3,
        line_spacing=1.16,
    )
    b0.add_p(
        "Với chu kỳ đo 5 phút mỗi lần trên hàng trăm điểm đo, dữ liệu giao thông vừa có dung lượng lớn vừa gắn chặt với cấu trúc mạng đường bộ. Quá trình khai thác tập dữ liệu này gặp bốn trở ngại kỹ thuật chính:",
        space_before=2,
        space_after=3,
        line_spacing=1.16,
    )
    b0.add_bullet(
        "",
        "Các công cụ xử lý trên máy đơn như Pandas hay NumPy phụ thuộc hoàn toàn vào dung lượng RAM vật lý. Khi quy mô đạt hàng chục triệu dòng (METR-LA: 7,09 triệu dòng; PEMS-BAY: 16,94 triệu dòng), các phép xoay trục, gom nhóm và tính cửa sổ trượt dễ gây tràn bộ nhớ (OOM).",
    )
    b0.add_bullet(
        "",
        "Thuật toán tìm kiếm láng giềng chính xác (Exact KNN) có độ phức tạp tuyến tính O(N · d) cho mỗi truy vấn. Khi số lượng vector cửa sổ trượt lên tới hàng triệu, thời gian quét vét cạn tăng nhanh và khó đáp ứng yêu cầu phản hồi dưới mili-giây.",
    )
    b0.add_bullet(
        "",
        "Dữ liệu cảm biến thực tế thường xuất hiện giá trị 0.0 do mất nguồn hoặc đứt đường truyền, bên cạnh các giá trị ngoại lai vượt ngưỡng vật lý. Nếu không phát hiện và làm sạch đúng quy tắc GIGO, các phép đo khoảng cách và phân tích phía sau sẽ bị sai lệch.",
    )
    b0.add_bullet(
        "",
        "Phần lớn nghiên cứu hiện nay chỉ thử nghiệm trên dữ liệu cao tốc nước ngoài mà ít khảo sát cấu trúc đồ thị đường đô thị tại Việt Nam cùng đặc trưng khí tượng mưa nhiệt đới.",
    )
    b0.add_p(
        "Xuất phát từ thực tế đó, nhóm triển khai đề tài xây dựng pipeline xử lý dữ liệu lớn giao thông trên đồ thị không - thời gian bằng Apache Spark kết hợp các kỹ thuật tìm kiếm láng giềng gần đúng (LSH/ANN), đánh giá thực nghiệm trên METR-LA và PEMS-BAY, đồng thời khảo sát ứng dụng trực quan hóa mạng lưới giao thông kết hợp thời tiết tại khu vực Ngã tư Hàng Xanh, TP.HCM.",
        space_before=2,
        space_after=3,
        line_spacing=1.16,
    )

    b0.add_p("2. Mục tiêu nghiên cứu", bold=True, space_before=4, space_after=2)
    b0.add_bullet("", "Xây dựng pipeline xử lý phân tán trên PySpark kết hợp định dạng Apache Parquet nén Snappy và phân vùng theo tháng, giảm 3,2× đến 7,1× dung lượng lưu trữ và hỗ trợ lọc dữ liệu ở tầng đĩa.", marker="1. ")
    b0.add_bullet("", "Kiểm tra tỷ lệ giá trị 0.0, giá trị khuyết, ngoại lai vật lý và phân bố IQR trên 24 triệu ô dữ liệu, đồng thời cài đặt quy trình nội suy tuyến tính có chặn trên lưới thời gian 5 phút.", marker="2. ")
    b0.add_bullet("", "So sánh thời gian thực thi, đỉnh bộ nhớ RAM và hệ số tăng tốc giữa Pandas và PySpark từ 1M đến 16,94M dòng nhằm xác định ngưỡng quy mô mà PySpark nhanh hơn Pandas và ngưỡng cạn bộ nhớ của Pandas.", marker="3. ")
    b0.add_bullet("", "Đánh giá sự đánh đổi giữa Recall@10, độ trễ truy vấn, tỷ lệ ứng viên và bộ nhớ chỉ mục của Exact KNN, Spark BRP-LSH và các chỉ mục FAISS (HNSW, IVF-Flat, IVF-PQ) trên quy mô lên đến hàng chục triệu vector.", marker="4. ")
    b0.add_bullet("", "Trích xuất đồ thị có hướng G = (V, E, W) khu vực Ngã tư Hàng Xanh gồm 20 nút và 37 cung đường, tích hợp chuỗi thời tiết Open-Meteo (2.160 giờ) lên Web Dashboard tương tác bằng Streamlit và Folium.", marker="5. ")

    b0.add_p("3. Đối tượng, phạm vi và phương pháp nghiên cứu", bold=True, space_before=4, space_after=2)
    b0.add_p(
        "Đối tượng nghiên cứu bao gồm chuỗi thời gian vận tốc giao thông đa biến gắn trên đồ thị không - thời gian, kiến trúc tính toán phân tán Apache Spark, lưu trữ cột Parquet, các giải thuật tìm kiếm tương đồng vector (Exact KNN, LSH, HNSW, IVF-Flat, IVF-PQ), cùng đồ thị đường bộ OpenStreetMap và chuỗi khí tượng Open-Meteo.",
        space_before=2,
        space_after=3,
        line_spacing=1.16,
    )
    b0.add_p(
        "Phạm vi thực nghiệm gồm hai tập dữ liệu cảm biến METR-LA (7.094.304 dòng, 207 cảm biến) và PEMS-BAY (16.937.700 dòng, 325 cảm biến) [16]. Phần ứng dụng đô thị khảo sát khu vực quanh Ngã tư Hàng Xanh trong bán kính 1.000 m trích xuất từ OpenStreetMap [18], rút gọn còn 20 nút giao trọng điểm HX_01–HX_20 và 37 cung đường E_01–E_37 trên 6 trục chính (nút biên HX_20 nằm ở khoảng cách 1.117,4 m), kết hợp 90 ngày (2.160 giờ) dữ liệu khí tượng từ Open-Meteo [17]. Đề tài tập trung vào hạ tầng xử lý dữ liệu lớn bằng Spark/Parquet [19], [20], quy trình làm sạch GIGO và tìm kiếm tương đồng quy mô lớn; đề tài không huấn luyện mô hình học sâu dự báo vận tốc như ST-GNN hay LSTM, nhưng chuẩn hóa sẵn dữ liệu sạch và ma trận trọng số Gaussian làm đầu vào cho hướng mở rộng này.",
        space_before=2,
        space_after=3,
        line_spacing=1.16,
    )

    # ==========================================================================
    # D. CHƯƠNG 1. TỔNG QUAN BÀI TOÁN VÀ CÁC CÔNG NGHỆ LIÊN QUAN
    # ==========================================================================
    b1 = SectionBuilder(doc, anchor_c1)
    b1.add_p(
        "Chương này đặt bài toán xử lý chuỗi thời gian giao thông trong bối cảnh Dữ liệu lớn, mô tả kiến trúc hệ thống ba tầng và khảo sát năm hướng nghiên cứu, công nghệ liên quan nhằm xác định phạm vi triển khai của đề tài."
    )

    b1.add_heading("Bối cảnh giao thông thông minh và đặc trưng 5V của dữ liệu lớn", level=2)
    b1.add_p(
        "Trong các đô thị hiện đại, hoạt động điều phối giao thông phụ thuộc nhiều vào khả năng thu thập và khai thác dữ liệu vận hành theo thời gian thực. Mạng lưới cảm biến vòng từ, camera nhận dạng và thiết bị định vị ghi nhận vận tốc trung bình, lưu lượng cùng mật độ phương tiện theo chu kỳ 5 phút tại hàng trăm vị trí. Dữ liệu thu được hội tụ đầy đủ năm đặc trưng của Dữ liệu lớn (5V):"
    )
    b1.add_bullet(
        "Volume (Dung lượng)",
        "Hai tập dữ liệu chuẩn gồm METR-LA (207 cảm biến × 34.272 mốc = 7.094.304 dòng trong 4 tháng) và PEMS-BAY (325 cảm biến × 52.116 mốc = 16.937.700 dòng trong 6 tháng). Tổng 24.032.004 bản ghi ở dạng bảng dài vượt quá vùng thao tác an toàn của các công cụ đơn máy khi thực hiện xoay trục, gom nhóm đa chiều và tính cửa sổ trượt.",
        italic_prefix=True,
    )
    b1.add_bullet(
        "Velocity (Tốc độ cập nhật)",
        "Các điểm đo phát sinh đều đặn mỗi 5 phút (12 bước mỗi giờ). Hệ thống vừa cần xử lý hiệu quả các lô dữ liệu tích lũy hàng chục triệu dòng, vừa cần truy vấn mẫu hình ùn tắc tương đồng trên cửa sổ 60 phút với độ trễ dưới 1 mili-giây.",
        italic_prefix=True,
    )
    b1.add_bullet(
        "Variety (Đa dạng nguồn dữ liệu)",
        "Hệ thống làm việc với bốn dạng dữ liệu khác nhau: chuỗi thời gian vận tốc đa biến dạng bảng dài phân vùng Parquet; đồ thị có hướng G = (V, E, W) lưu ở định dạng GraphML cùng ma trận trọng số Gaussian; dữ liệu JSON từ REST API khí tượng Open-Meteo; và tập vector dày đặc trong không gian R¹².",
        italic_prefix=True,
    )
    b1.add_bullet(
        "Veracity (Độ tin cậy)",
        "Dữ liệu cảm biến chịu ảnh hưởng từ lỗi mất nguồn, gián đoạn đường truyền hoặc sai số thiết bị. Kết quả kiểm tra thô cho thấy METR-LA có 575.302 ô bằng 0.0 (8,11%), chủ yếu do mất tín hiệu thay vì vận tốc thực; PEMS-BAY có 521 ô 0.0 và 868 ngoại lai vượt 80 mph. Nếu bỏ qua bước lọc nhiễu và nội suy, phép đo khoảng cách ở các bước sau sẽ bị sai lệch.",
        italic_prefix=True,
    )
    b1.add_bullet(
        "Value (Giá trị ứng dụng)",
        "Sự kết hợp giữa PySpark/Parquet, tìm kiếm láng giềng gần đúng và trực quan hóa đồ thị khu vực Ngã tư Hàng Xanh cho phép định lượng ngưỡng chuyển từ xử lý đơn máy sang phân tán, rút ngắn độ trễ truy vấn nhiều lần và cung cấp giao diện GIS phục vụ phân tích giao thông đô thị.",
        italic_prefix=True,
    )

    b1.add_p(
        "Bảng 1.1 tổng hợp thông số kỹ thuật, quy mô lưu trữ và đặc điểm chất lượng của bốn nguồn dữ liệu sử dụng trong đề tài."
    )
    b1.add_table(
        "Bảng 1.1: Tổng hợp đặc trưng 5V và thông số kỹ thuật 4 nguồn dữ liệu thực nghiệm",
        ["Nguồn dữ liệu", "Vai trò trong 5V", "Quy mô và tần suất", "Đặc điểm cấu trúc và chất lượng"],
        [
            ["METR-LA (Zenodo 5146275 [16])", "Volume, Velocity, Veracity", "207 nút, 34.272 mốc (5 phút), 7.094.304 dòng", "CSV 69,4 MiB sang Parquet 9,8 MiB (7,1×); 8,11% giá trị 0.0 (mất tín hiệu)"],
            ["PEMS-BAY (Zenodo 5146275 [16])", "Volume, Velocity, Veracity", "325 nút, 52.116 mốc (5 phút), 16.937.700 dòng", "CSV 81,8 MiB sang Parquet 25,4 MiB (3,2×); 99,99% hợp lệ, 868 ngoại lai > 80 mph, khuyết 1 giờ DST"],
            ["Đồ thị Hàng Xanh (OSMnx / OSM [18])", "Variety, Value", "20 nút (HX_01–HX_20), 37 cung đường (12,71 km)", "Đồ thị có hướng UTM 48N, 9 cung một chiều, σ = 626,83 m, ma trận Gaussian 33,8% khác 0"],
            ["Khí tượng Open-Meteo [17]", "Variety, Velocity, Value", "90 ngày (16/08–13/11/2026), 2.160 giờ", "JSON REST API gồm 4 biến mưa, nhiệt độ, độ ẩm, gió; 898 giờ có mưa (41,6%), dùng làm bối cảnh GIS TP.HCM"],
        ],
        [1.45, 1.15, 1.65, 2.05],
        font_pt=8.5,
    )

    b1.add_heading("Kiến trúc tổng thể pipeline dữ liệu lớn", level=2)
    b1.add_p(
        "Kiến trúc hệ thống được thiết kế thành ba tầng xử lý như Hình 1.1 nhằm đáp ứng đồng thời hai bài toán: xử lý phân tán hàng chục triệu bản ghi chuỗi thời gian và truy vấn vector độ trễ thấp, kèm nhánh trực quan hóa đô thị cho TP.HCM."
    )
    b1.add_p(
        "Ở Tầng 1 (Thu thập và chuẩn hóa đa nguồn), hệ thống tách riêng hai nhánh dữ liệu đầu vào. Nhánh dữ liệu chuẩn quy mô lớn tải METR-LA và PEMS-BAY từ Zenodo, chuyển từ bảng rộng CSV sang Parquet dạng dài 6 cột, phân vùng theo năm - tháng và nén Snappy. Nhánh nghiên cứu tình huống TP.HCM dùng OSMnx trích xuất mạng đường bán kính 1.000 m quanh Ngã tư Hàng Xanh và lấy chuỗi khí tượng 90 ngày từ Open-Meteo theo múi giờ Asia/Ho_Chi_Minh."
    )
    b1.add_p(
        "Ở Tầng 2 (Tiền xử lý GIGO và vector hóa trên Apache Spark), các phép kiểm tra giá trị 0.0, giá trị khuyết, ngoại lai vật lý và phân vị IQR được thực thi bằng Spark SQL DataFrame và hàm cửa sổ. Sau bước nội suy tuyến tính có chặn trên lưới 5 phút, hệ thống tạo các vector cửa sổ trượt 12 bước (trải dài 55 phút giữa mốc đầu và mốc cuối, đại diện khung quan sát 60 phút trong R¹²) và xuất qua Parquet trung gian nhằm tránh tràn vùng nhớ heap JVM."
    )
    b1.add_p(
        "Tầng 3 tách thành hai nhánh độc lập là thực nghiệm hiệu năng (3A) và trực quan hóa GIS (3B). Nhánh 3A so sánh thời gian chạy, đỉnh RAM và hệ số tăng tốc giữa Pandas với PySpark từ 1M đến 16,94M dòng, đồng thời đánh giá các thuật toán tìm kiếm Exact KNN, Spark BRP-LSH và FAISS (HNSW, IVF-Flat, IVF-PQ). Nhánh 3B kiểm tra cấu trúc đồ thị Hàng Xanh, đối chiếu 9 cung một chiều với OpenStreetMap và tích hợp lớp bối cảnh mưa Open-Meteo lên Web Dashboard Streamlit và Folium."
    )

    b1.add_figure(FIG_1_1, "Hình 1.1: Kiến trúc tổng thể pipeline xử lý dữ liệu lớn giao thông đồ thị không - thời gian", width_in=5.9)
    b1.add_p(
        "Bảng 1.2 trình bày cách ánh xạ ba tầng xử lý trên vào cấu trúc mã nguồn triển khai của dự án."
    )
    b1.add_table(
        "Bảng 1.2: Ánh xạ các phân hệ kiến trúc trên kho mã nguồn",
        ["Thư mục", "Thành phần và kịch bản chính", "Vai trò trong pipeline", "Thành viên phụ trách chính"],
        [
            ["01_data_ingestion/", "Tải Zenodo, trích xuất đồ thị Hàng Xanh, API Open-Meteo, kiểm tra chất lượng GIGO", "Tầng 1: Thu thập và kiểm tra dữ liệu", "Phạm Thành Trung, Trần Hoàng Hôn"],
            ["02_pyspark_gigo/", "spark_env_check.py, chuẩn hóa lược đồ Parquet, spark_tuning.py, làm sạch GIGO", "Tầng 2: Lưu trữ và tiền xử lý Spark", "Nguyễn Duy Khang, Phạm Thành Trung"],
            ["03_benchmarks_similarity/", "benchmark_profiler.py, so sánh Pandas và Spark (1M–17M), KNN, LSH và FAISS", "Tầng 3A: Đánh giá hiệu năng và ANN", "Vũ Văn Duy, Nguyễn Duy Khang"],
            ["04_hcm_dashboard/", "build_gis_inspection_map.py, đối chiếu OpenStreetMap, ứng dụng Streamlit đa trang", "Tầng 3B: GIS TP.HCM và Web Dashboard", "Vũ Văn Duy, Trần Hoàng Hôn"],
        ],
        [1.35, 2.25, 1.45, 1.25],
        font_pt=8.3,
    )

    b1.add_heading("Khảo sát các nghiên cứu và công nghệ liên quan", level=2)
    b1.add_p(
        "Các thành phần trong hệ thống kế thừa từ năm nhóm công trình tiêu biểu về đồ thị giao thông, điện toán phân tán, băm nhạy cảm vị trí, tìm kiếm vector và trích xuất mạng đường bộ."
    )
    b1.add_p(
        "Trong hướng biểu diễn dữ liệu giao thông không - thời gian, Li và cộng sự (ICLR 2018) [1] đề xuất mô hình DCRNN mô tả mạng đường bộ bằng đồ thị có hướng G = (V, E, W) với trọng số tính theo hàm nhân Gaussian trên khoảng cách ngắn nhất, đồng thời công bố hai bộ dữ liệu chuẩn METR-LA (207 cảm biến) và PEMS-BAY (325 cảm biến). Tuy nhiên, bộ dữ liệu trong công trình này lưu ở dạng HDF5/Pickle phục vụ huấn luyện đơn máy và chưa xét đến bài toán phân vùng lưu trữ phân tán hay truy vấn trạng thái tương đồng ở quy mô hàng chục triệu vector."
    )
    b1.add_p(
        "Về hạ tầng xử lý phân tán trong bộ nhớ, Zaharia và cộng sự (Communications of the ACM, 2016) [2] chỉ ra lợi thế của RDD, đồ thị thực thi DAG và đánh giá lười so với Hadoop MapReduce vốn phải ghi đĩa sau mỗi pha xử lý. Kết hợp thêm Spark SQL với bộ tối ưu Catalyst và động cơ Tungsten của Armbrust và cộng sự [8] cùng lưu trữ cột Parquet [10], [19], nền tảng PySpark 3.5 giúp khắc phục giới hạn RAM máy đơn cho các phép toán cửa sổ trượt từ 1M đến 16,94M dòng."
    )
    b1.add_p(
        "Với bài toán tìm kiếm láng giềng gần đúng, Indyk và Motwani (ACM STOC 1998) [3] đặt nền móng cho LSH thông qua họ hàm băm (r_{1}, r_{2}, p_{1}, p_{2})-nhạy cảm. Bằng cơ chế khuếch đại AND/OR trên nhiều bảng băm độc lập, LSH giảm độ phức tạp truy vấn từ tuyến tính O(N · d) xuống dưới tuyến tính O(d · N^{ρ}) kèm bảo đảm xác suất. Đề tài vận dụng khung lý thuyết này để phân tích giới hạn của cài đặt BucketedRandomProjectionLSH (chỉ dùng khuếch đại OR) trong Spark MLlib trên không gian 12 chiều."
    )
    b1.add_p(
        "Ở hướng lập chỉ mục vector tốc độ cao, Johnson, Douze và Jégou (IEEE TBD 2021) [4] giới thiệu thư viện FAISS cùng thuật toán chọn phần tử WarpSelect và chỉ mục nén IVF-PQ tiết kiệm bộ nhớ; cấu trúc đồ thị HNSW do Malkov và Yashunin [14] đề xuất sau đó cũng được tích hợp rộng rãi vào FAISS. Trong đề tài, FAISS được sử dụng cho cả chuẩn vét cạn (có tinh lọc float64 để loại sai số số học float32) lẫn các chỉ mục HNSW, IVF-Flat và IVF-PQ phục vụ truy vấn dưới mili-giây."
    )
    b1.add_p(
        "Liên quan đến mô hình hóa mạng đường đô thị, Boeing (Elsevier CEUS 2017) [5] xây dựng thư viện OSMnx cho phép trích xuất mạng đường từ OpenStreetMap thành cấu trúc MultiDiGraph của NetworkX, giữ nguyên hình học chiếu phẳng UTM, độ dài cạnh và chiều lưu thông một chiều. Do đồ thị OSMnx mang tính tĩnh, đề tài kết hợp đồ thị cụm Ngã tư Hàng Xanh (20 nút, 37 cung) với chuỗi dữ liệu khí tượng Open-Meteo trên giao diện bản đồ tương tác."
    )

    b1.add_table(
        "Bảng 1.3: So sánh các công trình liên quan và hướng tiếp cận của đề tài",
        ["Tiêu chí đối chiếu", "Li et al. (2018) [1]", "Zaharia et al. (2016) [2]", "Indyk và Motwani [3]", "Johnson et al. (2021) [4]", "Boeing (2017) [5]", "Đề tài này (2026)"],
        [
            ["Trọng tâm", "Dự báo DCRNN", "Hạ tầng Spark", "Lý thuyết LSH", "Chỉ mục FAISS", "Đồ thị OSMnx", "Pipeline Big Data, LSH/ANN và TP.HCM"],
            ["Quy mô", "7M–17M dòng", "Petabytes", "Vector đa chiều", "Hàng tỷ vector", "Đồ thị đô thị", "1M–17M dòng và 20 nút TP.HCM"],
            ["Lưu trữ", "HDF5 / Pickle", "RDD [2]; Spark SQL [8]", "RAM thuần", "IVF-PQ (GPU)", "GraphML", "Parquet phân vùng theo tháng"],
            ["Phân tán", "Không", "Có (cụm Spark)", "Không", "Đơn node CPU/GPU", "Không", "PySpark đa lõi và Arrow"],
            ["Tìm kiếm", "Không", "Không", "LSH lý thuyết", "IVF-PQ (GPU)", "Không", "So sánh KNN, LSH và FAISS"],
            ["Dữ liệu Việt Nam", "Không (Mỹ)", "Không", "Không", "Không", "Không", "Nghiên cứu tình huống Hàng Xanh"],
        ],
        [0.95, 0.85, 0.85, 0.85, 0.90, 0.80, 1.10],
        font_pt=8.4,
    )

    b1.add_heading("Khoảng trống nghiên cứu và phạm vi đề tài", level=2)
    b1.add_p(
        "Từ đối chiếu các công trình tại Bảng 1.3, đề tài tập trung giải quyết ba vấn đề còn bỏ ngỏ:"
    )
    b1.add_bullet(
        "",
        "Các nghiên cứu dự báo giao thông như [1] lưu dữ liệu dạng HDF5/Pickle cho máy đơn và chưa định lượng ngưỡng cạn bộ nhớ hay điểm giao hiệu năng giữa công cụ đơn máy và xử lý phân tán. Đề tài chuẩn hóa lược đồ Parquet 6 cột (TIMESTAMP_NTZ) nén Snappy giảm 3,2× đến 7,1× dung lượng, đồng thời đo độc lập hiệu năng Pandas và PySpark từ 1M đến 16,94M dòng.",
        marker="1. ",
    )
    b1.add_bullet(
        "",
        "Chưa có đánh giá thực nghiệm hệ thống giải thích vì sao Spark BucketedRandomProjectionLSH bộc lộ hạn chế trên vector cửa sổ trượt 12 chiều (chỉ có khuếch đại OR, phát sinh chi phí lập lịch theo từng truy vấn) khi đặt cạnh FAISS HNSW và Exact KNN. Đề tài đo đồng bộ Recall@10, độ trễ truy vấn, tỷ lệ ứng viên và bộ nhớ chỉ mục, kèm xử lý sai số số học float32.",
        marker="2. ",
    )
    b1.add_bullet(
        "",
        "Các thử nghiệm thường dừng ở bộ dữ liệu cao tốc Mỹ mà ít xây dựng cấu trúc đồ thị đường đô thị thực tế tại Việt Nam gắn với điều kiện mưa nhiệt đới. Đề tài trích xuất đồ thị khu vực Ngã tư Hàng Xanh (20 nút, 37 cung) có kiểm chứng chiều lưu thông trên OpenStreetMap và tích hợp 90 ngày dữ liệu khí tượng Open-Meteo lên Web Dashboard GIS.",
        marker="3. ",
    )

    b1.add_p(
        "Bảng 1.4 tóm lược mối liên hệ giữa ba vấn đề trên với giải pháp triển khai và kết quả định lượng của đề tài."
    )
    b1.add_table(
        "Bảng 1.4: Ánh xạ vấn đề nghiên cứu, giải pháp kỹ thuật và kết quả định lượng",
        ["Vấn đề cần giải quyết", "Giải pháp kỹ thuật trong đề tài", "Kết quả định lượng và sản phẩm"],
        [
            ["Tràn RAM đơn máy và nhiễu GIGO", "Parquet phân vùng theo tháng, làm sạch GIGO bằng PySpark Window và xuất qua Parquet trung gian", "Nén đĩa 3,2×–7,1×; PySpark ổn định ở 16,94M dòng (4,18 s) khi Pandas vượt ngưỡng bộ nhớ"],
            ["Chi phí vét cạn O(N · d) của Exact KNN", "So sánh Exact KNN (Flat fp32 + tinh lọc fp64), Spark BRP-LSH và FAISS HNSW/IVF (M = 32)", "FAISS HNSW đạt 0,148 ms (35×) ở 1,41M; 0,204 ms (113×) ở 6,28M và 0,516 ms (158×) ở 16,92M (Recall@10 từ 0,974 đến 0,997)"],
            ["Thiếu mô hình đồ thị đô thị TP.HCM gắn bối cảnh thời tiết", "Đồ thị OSMnx Hàng Xanh (20 nút, 37 cung), chuỗi mưa Open-Meteo 90 ngày và Web Dashboard Streamlit/Folium", "Đối chiếu đầy đủ 9 cung một chiều trên OpenStreetMap, ma trận Gaussian σ = 626,83 m và ứng dụng Web 4 trang"],
        ],
        [1.75, 2.25, 2.30],
        font_pt=8.4,
    )

    b1.add_heading("Bố cục quyển báo cáo", level=2)
    b1.add_p(
        "Báo cáo gồm Phần Mở đầu, ba chương nội dung, Phần Kết luận và Danh mục Tài liệu tham khảo. Chương 1 trình bày bối cảnh bài toán, đặc trưng 5V, kiến trúc pipeline, khảo sát công trình liên quan và phạm vi nghiên cứu. Chương 2 trình bày cơ sở lý thuyết về Apache Spark, lưu trữ Parquet, tiền xử lý GIGO, đồ thị không - thời gian G = (V, E, W), các thuật toán tìm kiếm láng giềng và yêu cầu đồng bộ dữ liệu cho mô hình hồi quy thời tiết mở rộng. Chương 3 mô tả dữ liệu, môi trường triển khai, kết quả tinh chỉnh Spark, bốn kịch bản thực nghiệm và Web Dashboard. Cuối cùng là phần Kết luận, đánh giá hạn chế và hướng phát triển."
    )

    # ==========================================================================
    # E. CHƯƠNG 2. PHƯƠNG PHÁP ÁP DỤNG CHO BÀI TOÁN
    # ==========================================================================
    b2 = SectionBuilder(doc, anchor_c2)
    b2.add_p(
        "Chương 2 trình bày cơ sở lý thuyết và thiết kế toán học cho pipeline xử lý dữ liệu lớn giao thông, bao gồm kiến trúc Apache Spark và lưu trữ cột Parquet, quy trình tiền xử lý GIGO, biểu diễn mạng đường bộ bằng đồ thị có hướng trọng số Gaussian, các thuật toán tìm kiếm láng giềng quy mô lớn và yêu cầu đồng bộ dữ liệu cho bài toán phân tích tác động thời tiết."
    )

    # --- 2.1 ---
    b2.add_heading("Kiến trúc tính toán phân tán Apache Spark và lưu trữ cột Parquet", level=2)

    b2.add_heading("Từ mô hình MapReduce đến mô hình tính toán trong bộ nhớ", level=3)
    b2.add_p(
        "Mô hình lập trình phân tán MapReduce (Dean và Ghemawat [6]) biểu diễn một tác vụ xử lý dữ liệu lớn qua hai hàm: map biến đổi từng bản ghi đầu vào thành danh sách cặp khóa - giá trị trung gian, còn reduce tổng hợp toàn bộ giá trị cùng khóa sau pha trộn và sắp xếp qua mạng:"
    )
    b2.add_equation("map: (k_{1}, v_{1}) → list(k_{2}, v_{2}),   reduce: (k_{2}, list(v_{2})) → list(v_{2})", "(2.1)")
    b2.add_p(
        "Công trình [6] vận hành trên hệ thống tệp Google File System (GFS) với khối cố định 64 MB; dạng reduce tổng quát list(v₃) là cách Apache Hadoop mở rộng kiểu giá trị đầu ra. Hệ thống tệp phân tán HDFS đi kèm Hadoop chia tệp thành các khối 128 MB, nhân bản mỗi khối 3 lần trên DataNode và quản lý siêu dữ liệu tại NameNode nhằm giữ tính toán gần dữ liệu. Tuy nhiên, hạn chế lớn của MapReduce đối với pipeline chuỗi thời gian là mọi kết quả trung gian giữa các tác vụ liên tiếp đều phải tuần tự hóa và ghi xuống đĩa phân tán. Với chuỗi xử lý gồm đọc dữ liệu, xoay trục, làm sạch GIGO, tạo cửa sổ trượt 12 bước và băm LSH, chi phí đọc - ghi đĩa lặp lại sẽ chiếm phần lớn thời gian thực thi."
    )
    b2.add_p(
        "Apache Spark (Zaharia và cộng sự [2], [7]) khắc phục nút thắt I/O này bằng cấu trúc RDD — tập dữ liệu bất biến chia thành nhiều phân hoạch (partition) và lưu trực tiếp trong RAM giữa các bước tính toán. Thay vì sao chép dữ liệu trung gian để chịu lỗi, RDD duy trì đồ thị dòng dõi (lineage) ghi lại chuỗi biến đổi; khi một phân hoạch gặp sự cố, hệ thống tính lại đúng phần bị mất từ dữ liệu gốc hoặc điểm lưu gần nhất."
    )

    b2.add_heading("Đồ thị thực thi DAG, phụ thuộc hẹp/rộng và ranh giới Stage", level=3)
    b2.add_p(
        "Các phép toán trên RDD và DataFrame của Spark được chia làm hai loại theo cơ chế đánh giá lười (Lazy Evaluation):"
    )
    b2.add_bullet("Biến đổi (Transformations)", "Các phép chọn cột, lọc điều kiện, tạo cột mới hay phân hoạch lại chỉ ghi nhận toán tử vào kế hoạch logic mà chưa thực thi ngay.", italic_prefix=True)
    b2.add_bullet("Hành động (Actions)", "Các phép đếm dòng, thu hồi kết quả hoặc ghi tệp Parquet mới kích hoạt DAGScheduler biên dịch chuỗi biến đổi thành đồ thị DAG và gửi tác vụ xuống Executor.", italic_prefix=True)
    b2.add_p(
        "Dựa vào quan hệ dữ liệu giữa các phân hoạch, DAGScheduler chia DAG thành các Stage tại mỗi ranh giới trao đổi mạng:"
    )
    b2.add_bullet("Phụ thuộc hẹp (Narrow Dependency)", "Mỗi phân hoạch cha chỉ cấp dữ liệu cho tối đa một phân hoạch con (như lọc hoặc biến đổi theo dòng). Các phép này được gộp ống trên RAM mà không cần truyền qua mạng.", italic_prefix=True)
    b2.add_bullet("Phụ thuộc rộng (Wide Dependency)", "Một phân hoạch con phụ thuộc vào nhiều phân hoạch cha (như gom nhóm, kết nối bảng không đồng phân hoạch hoặc hàm cửa sổ theo mã cảm biến). Phép toán này buộc phải thực hiện pha trộn dữ liệu (shuffle) qua mạng và kết thúc một Stage.", italic_prefix=True)
    b2.add_p("Bỏ qua chi phí lập lịch, thời gian hoàn thành một Stage gồm P tác vụ song song bị chặn bởi tác vụ chậm nhất:")
    b2.add_equation("T_{stage} ≈ max_{1 ≤ p ≤ P} (T_{read}^{(p)} + T_{compute}^{(p)} + T_{write}^{(p)})", "(2.2)")
    b2.add_p(
        "Biểu thức (2.2) giải thích hai hiện tượng quan sát được trong thực nghiệm. Ở quy mô nhỏ (1M dòng), chi phí khởi tạo JVM và lập lịch chiếm tỷ trọng lớn nên PySpark chậm hơn Pandas. Ngược lại, khi cố định quá ít phân hoạch shuffle (như 8 phân hoạch trên CPU 6 lõi), các tác vụ chia thành hai đợt mất cân bằng và mỗi tác vụ phải sắp xếp khối dữ liệu lớn."
    )
    b2.add_p(
        "Ở bước tạo vector cửa sổ trượt 12 mốc, khung cửa sổ được phân hoạch theo mã cảm biến và sắp xếp tăng dần theo dấu thời gian trên 11 bước liền trước đến bước hiện tại. Thao tác này chỉ phát sinh đúng một pha shuffle theo mã cảm biến; sau đó từng phân hoạch được sắp xếp cục bộ và trượt cửa sổ tuần tự. Vì 207 cảm biến METR-LA và 325 cảm biến PEMS-BAY đều có số mốc thời gian bằng nhau, tải tính toán phân bố đều và tránh hiện tượng lệch dữ liệu (data skew)."
    )

    b2.add_heading("Spark SQL, bộ tối ưu hóa Catalyst, động cơ Tungsten và Apache Arrow", level=3)
    b2.add_p(
        "Từ Spark 2.x–3.x, DataFrame lưu lược đồ tường minh để bộ tối ưu truy vấn Catalyst (Armbrust và cộng sự [8]) tối ưu kế hoạch qua bốn pha liên tiếp: phân giải tên và kiểu cột (Analysis), tối ưu logic bằng đẩy vị từ và cắt tỉa cột (Logical Optimization), lập kế hoạch vật lý theo mô hình chi phí (Physical Planning) và sinh mã thực thi (Code Generation). Khi bật AQE trên Spark 3.5, bộ lập lịch tự đo dung lượng shuffle thực tế và gộp các phân hoạch nhỏ theo ngưỡng kích thước mục tiêu (tinh chỉnh về 16 MB để phù hợp kích thước tệp Parquet nén Snappy)."
    )
    b2.add_p(
        "Ở tầng vật lý, động cơ Tungsten lưu bản ghi theo định dạng nhị phân gọn UnsafeRow nhằm giảm áp lực thu gom rác JVM, đọc Parquet theo lô cột vector hóa và biên dịch chuỗi toán tử liền kề (quét, lọc, chiếu, tổng hợp) thành một vòng lặp bytecode Java duy nhất nhờ Whole-Stage Code Generation, kế thừa mô hình produce/consume của Neumann [9] (vốn sinh mã máy qua LLVM trên hệ thống HyPer)."
    )
    b2.add_p(
        "Tại ranh giới giữa JVM và tiến trình Python, Spark dùng định dạng bộ nhớ cột Apache Arrow để trao đổi dữ liệu theo lô thay cho tuần tự hóa pickle từng dòng. Nhóm bật Arrow và tắt chế độ tự động chuyển ngược về pickle nhằm phát hiện sớm lỗi tương thích kiểu dữ liệu. Ở bước trượt 1 với hàng chục triệu vector, việc thu hồi trực tiếp cột mảng về DataFrame Pandas làm tràn vùng nhớ heap JVM trên PEMS-BAY 16,92M vector. Giải pháp chuyển sang ghi 12 cột float32 ra tệp Parquet trung gian rồi đọc bằng PyArrow vào mảng NumPy cấp phát sẵn giúp giảm đỉnh RAM từ 6.265 MiB xuống 3.422 MiB trên METR-LA và xử lý ổn định PEMS-BAY với driver 2 GB. Bảng 2.1 tổng hợp bộ tham số Spark 3.5 sử dụng trong đồ án."
    )
    b2.add_table(
        "Bảng 2.1: Đối chiếu cấu hình Apache Spark 3.5 sử dụng trong đồ án",
        ["Khóa cấu hình Spark", "Mặc định", "Cơ sở (8 phân hoạch)", "Tinh chỉnh", "Vai trò trong pipeline"],
        [
            ["spark.driver.memory", "1g", "4g", "4g (2g với FAISS)", "4g cho xử lý Spark thuần; 2g để nhường RAM cho FAISS HNSW"],
            ["spark.sql.execution.arrow.pyspark.enabled", "false", "true", "true", "Truyền lô cột Arrow giữa JVM và Python"],
            ["spark.sql.execution.arrow.pyspark.fallback.enabled", "true", "false", "false", "Phát hiện sớm lỗi Arrow thay vì chuyển âm thầm về pickle"],
            ["spark.sql.shuffle.partitions", "200", "8", "8 × số lõi (48)", "Cân bằng độ song song khi shuffle theo mã cảm biến"],
            ["spark.sql.adaptive.enabled / coalescePartitions", "true", "true", "true (tường minh)", "AQE gộp phân hoạch nhỏ sau shuffle theo kích thước thực tế"],
            ["spark.sql.adaptive.advisoryPartitionSizeInBytes", "64m", "64m", "16m", "Phù hợp kích thước nhỏ gọn của tệp Parquet Snappy"],
            ["spark.serializer", "Java", "Java", "KryoSerializer", "Tuần tự hóa nhanh và gọn hơn cho RDD của Spark LSH"],
            ["spark.driver.maxResultSize", "1g", "1g", "1g", "Giới hạn thu gom kết quả lớn về driver; chuyển qua Parquet trung gian"],
        ],
        [1.95, 0.65, 0.85, 1.05, 1.80],
        font_pt=8.2,
    )

    b2.add_heading("Định dạng lưu trữ cột Parquet, nén Snappy và quy ước lược đồ", level=3)
    b2.add_p(
        "Apache Parquet là định dạng lưu trữ cột lai kế thừa kiến trúc Dremel (Melnik và cộng sự [10]). Khác với CSV lưu tuần tự theo dòng, mỗi tệp Parquet trong từng thư mục phân vùng theo tháng (year_month=YYYY-MM) tổ chức dữ liệu theo ba tầng: nhóm dòng (Row Group, chuẩn 128 MB) chia bảng theo chiều ngang; các khối cột (Column Chunk) lưu liên tiếp giá trị của từng cột (timestamp và sensor_id dùng mã hóa từ điển kết hợp RLE và nén Snappy, còn speed dùng Float64 nén Snappy); và phần cuối tệp (Footer) lưu lược đồ cùng thống kê min, max và số lượng null cho từng khối cột."
    )
    b2.add_p(
        "Khi truy vấn lọc theo tháng và chỉ đọc hai cột sensor_id, speed, bộ tối ưu Catalyst tạo kế hoạch vật lý chỉ mở đúng thư mục tháng liên quan và giải nén đúng hai cột cần thiết. Kiến trúc này đem lại năm ưu điểm kỹ thuật:"
    )
    b2.add_bullet("Cắt tỉa cột", "Truy vấn chỉ cần đọc p trên tổng số C cột sẽ bỏ qua hoàn toàn các cột còn lại ngay ở tầng đĩa.", italic_prefix=True)
    b2.add_bullet("Bỏ qua nhóm dòng", "Điều kiện lọc như speed > 60 đối chiếu với thống kê min, max ở cuối tệp để loại cả khối không thỏa mãn mà không cần giải nén.", italic_prefix=True)
    b2.add_bullet("Phân vùng thư mục Hive", "Tổ chức thư mục theo năm - tháng cho phép bỏ qua các tháng nằm ngoài phạm vi truy vấn.", italic_prefix=True)
    b2.add_bullet("Mã hóa từ điển và RLE", "Các giá trị cùng cột nằm liền kề nên mã hóa từ điển (207 cảm biến METR-LA chỉ cần 8 bit mỗi mã) và RLE nén chuỗi lặp lại hiệu quả.", italic_prefix=True)
    b2.add_bullet("Nén Snappy", "Thuật toán họ LZ77 tối ưu tốc độ giải nén cho các tác vụ phân tích đọc lặp lại nhiều lần.", italic_prefix=True)
    b2.add_p(
        "Theo đặc tả Apache Parquet [19], dữ liệu dạng bảng dài gồm 6 cột (timestamp, sensor_id, speed, hour, day_of_week, year_month) được sắp xếp theo khóa (timestamp, sensor_id). Do mỗi mốc thời gian lặp lại trên 207 dòng liên tiếp của METR-LA, RLE nén rất tốt cột timestamp, giúp giảm dung lượng METR-LA từ 69,4 MiB CSV xuống 9,8 MiB Parquet (7,1×) và PEMS-BAY từ 81,8 MiB (chính xác 81,75 MiB) xuống 25,4 MiB (3,2×). Thử nghiệm đảo thứ tự sắp xếp thành (sensor_id, timestamp) làm dung lượng METR-LA tăng lên 20,9 MiB. Cột timestamp được lưu kiểu TIMESTAMP_NTZ theo micro-giây để tương thích PySpark 3.5 [20] và tránh dịch múi giờ tự động."
    )

    # --- 2.2 ---
    b2.add_heading("Nguyên lý GIGO và cơ sở toán học tiền xử lý chuỗi thời gian", level=2)

    b2.add_heading("Phân loại dữ liệu rác trong cảm biến giao thông", level=3)
    b2.add_p(
        "Độ tin cậy của phép đo tương đồng phụ thuộc trực tiếp vào chất lượng chuỗi vận tốc đầu vào theo nguyên lý GIGO. Kiểm tra 7.094.304 ô dữ liệu thô của METR-LA và 16.937.700 ô của PEMS-BAY cho thấy bốn dạng bất thường chính:"
    )
    b2.add_bullet("Giá trị 0.0 giả mạo", "Khi cảm biến mất nguồn hoặc đứt đường truyền, hệ thống ghi nhận 0.0 mph thay vì null. METR-LA chứa 575.302 ô bằng 0.0 (8,1094%), trong đó có những giờ cả 207 cảm biến đồng loạt báo 0.0 và cảm biến 718076 có tỷ lệ 0.0 lên đến 20,10%.", italic_prefix=True)
    b2.add_bullet("Giá trị khuyết và khoảng hở lưới thời gian", "Tệp CSV nguồn không chứa NaN tường minh, nhưng quy ước đổi giờ mùa hè (DST) trên PEMS-BAY tạo ra khoảng trống 1 giờ trên lưới 5 phút.", italic_prefix=True)
    b2.add_bullet("Ngoại lai vật lý", "Vận tốc âm (s < 0) hoặc vượt giới hạn vật lý đường cao tốc (s > 80 mph). PEMS-BAY có 868 điểm vượt 80 mph (0,0051%), được chuyển thành thiếu trước khi xét nội suy.", italic_prefix=True)
    b2.add_bullet("Vận tốc thấp do ùn tắc thật", "Các giá trị dương trong khoảng (0; 43 mph) phản ánh ùn tắc thực tế nên cần được giữ nguyên để phục vụ truy vấn mẫu hình kẹt xe.", italic_prefix=True)

    b2.add_heading("Nội suy tuyến tính có chặn và kiểm soát khoảng thiếu trên lưới 5 phút", level=3)
    b2.add_p(
        "Các giá trị 0.0 giả mạo, null/NaN và vận tốc ngoài miền (0, 80] mph được chuyển thành thiếu để xét nội suy theo từng cảm biến. Nội suy tuyến tính chỉ áp dụng khi tồn tại đủ hai mốc neo hợp lệ cách nhau không quá 20 phút trên lưới Δ = 5 phút, tương ứng tối đa M_{max} = 3 điểm thiếu liên tiếp:"
    )
    b2.add_equation("ŝ_{i}(t) = s_{i}(t_{a}) + [(t − t_{a}) / (t_{b} − t_{a})] · (s_{i}(t_{b}) − s_{i}(t_{a})),   (t_{b} − t_{a})/Δ − 1 ≤ M_{max}", "(2.3)")
    b2.add_p(
        "Những điểm thiếu nằm ở biên đầu/cuối chuỗi, kéo dài quá 3 bước liên tiếp hoặc đi qua bước nhảy DST 65 phút không đủ điều kiện nội suy và sẽ bị loại khỏi tập sạch. Quy trình không điền tiến, không điền lùi, không thay bằng trung vị và không tự sinh mốc thời gian mới. Vì bản sạch vẫn giữ nguyên nhãn thời gian nguồn nên có thể còn khoảng hở tại các vị trí đã loại; do đó, bước tạo cửa sổ trượt 12 mốc bắt buộc kiểm tra hiệu thời gian giữa mốc cuối và mốc đầu đúng bằng 55 phút để tránh nối nhầm qua khoảng gián đoạn."
    )
    b2.add_p(
        "Toàn bộ quy trình GIGO chạy bằng PySpark DataFrame và hàm cửa sổ: trước hết chuẩn hóa cột thời gian TIMESTAMP_NTZ và đánh dấu các giá trị lỗi thành thiếu, song song thống kê phân vị IQR theo từng cảm biến; tiếp theo quét xuôi và ngược thời gian để tìm hai mốc neo kề và thực hiện nội suy cho các khoảng thiếu không vượt quá 20 phút; cuối cùng loại các dòng chưa khôi phục, kiểm tra điều kiện đầu ra và ghi tệp Parquet nén Snappy. Ngưỡng IQR mặc định chỉ phục vụ thống kê, không dùng để xóa điểm ùn tắc, và đơn vị vận tốc mph được giữ nguyên."
    )

    b2.add_heading("Đánh giá ngoại lai bằng khoảng tứ phân vị IQR", level=3)
    b2.add_p(
        "Sau khi tách giá trị 0.0 giả mạo và ngoại lai vật lý, phân bố vận tốc hợp lệ s ∈ (0, 80] mph được đánh giá bằng khoảng tứ phân vị IQR = Q₃ − Q₁ với hai ngưỡng hàng rào:"
    )
    b2.add_equation("Fence_{low} = Q_{1} − 1,5 · IQR,   Fence_{high} = Q_{3} + 1,5 · IQR", "(2.4)")
    iqr_counts = []
    for dataset in ("metr_la", "pems_bay"):
        audit_path = BASE_DIR / "data" / "interim" / f"{dataset}_cleaned_gigo_report.json"
        audit_stats = json.loads(audit_path.read_text(encoding="utf-8"))["before_cleaning"]
        iqr_counts.append(f"{audit_stats['iqr_candidate_count']:,}".replace(",", "."))
    b2.add_p(
        "Kiểm toán gộp toàn tập cho hàng rào [43,0625; 80,5625] mph trên METR-LA và [54,00; 75,60] mph trên PEMS-BAY. "
        "Trong GIGO, PySpark dùng percentile_approx để tính phân vị theo từng cảm biến trước nội suy. "
        f"Hai báo cáo JSON ghi {iqr_counts[0]} ứng viên trên METR-LA và {iqr_counts[1]} trên PEMS-BAY. "
        "Chế độ flag giữ các quan sát này vì tốc độ thấp có thể phản ánh ùn tắc. "
        "Dữ liệu sạch giữ đơn vị mph để khoảng cách Euclid giữa các vector vận tốc có cùng thang đo."
    )

    # --- 2.3 ---
    b2.add_heading("Biểu diễn đồ thị không - thời gian G = (V, E, W) và ma trận Gaussian", level=2)

    b2.add_heading("Định nghĩa không gian đồ thị có hướng và khoảng cách Dijkstra", level=3)
    b2.add_p(
        "Vận tốc giao thông chịu ràng buộc chặt bởi topo mạng đường bộ: tuyến một chiều tạo tính bất đối xứng giữa thượng lưu và hạ lưu, còn hai tuyến song song ngăn cách bởi kênh rạch tuy gần nhau theo đường chim bay nhưng có quãng đường di chuyển thực tế dài hơn nhiều. Mạng lưới giao thông được biểu diễn hình thức dưới dạng đồ thị có hướng có trọng số:"
    )
    b2.add_equation("G = (V, E, W)", "(2.5)")
    b2.add_p(
        "Trong đó V = {v_{1}, ..., v_{N}} là tập đỉnh (207 cảm biến METR-LA, 325 cảm biến PEMS-BAY hoặc 20 nút giao trọng điểm HX_01–HX_20 tại khu vực Hàng Xanh); E ⊆ V × V là tập cung có hướng biểu diễn kết nối lưu thông hợp pháp (tuyến hai chiều gồm hai cung ngược chiều nhau; đồ thị Hàng Xanh có |E| = 37 cung gồm 14 cặp hai chiều và 9 cung một chiều). Khoảng cách mạng lưới dist(v_{i}, v_{j}) được tính bằng thuật toán Dijkstra trên độ dài cạnh tính theo mét trong hệ tọa độ phẳng UTM Zone 48N (EPSG:32648):"
    )
    b2.add_equation("dist(v_{i}, v_{j}) = min_{p ∈ P(vᵢ, vⱼ)} ∑_{e ∈ p} length(e)   (hoặc +∞ nếu không liên thông)", "(2.6)")

    b2.add_heading("Hàm nhân Gaussian ngưỡng cắt (κ, ε) và ma trận Laplacian", level=3)
    b2.add_p(
        "Kế thừa cách xây dựng của DCRNN (Li và cộng sự [1]), ma trận trọng số không gian W ∈ [0, 1]^{N×N} được xác định bằng hàm nhân Gaussian ngưỡng cắt:"
    )
    b2.add_equation("W_{ij} = 1 (i = j);  exp(−dist(v_{i}, v_{j})^{2} / σ^{2}) (dist ≤ κ, W_{ij} ≥ ε);  0 (ngược lại)", "(2.7)")
    b2.add_p(
        "Băng thông σ là độ lệch chuẩn tổng thể (ddof = 0) của toàn bộ các khoảng cách đường đi ngắn nhất hữu hạn khác 0 trên đồ thị. Với đồ thị Hàng Xanh, qua 343 cặp đường đi có hướng hữu hạn (trung bình μ_{dist} = 1.257,44 m), độ lệch chuẩn đạt σ = 626,83 m. Bản đồ thị kiểm định dùng ngưỡng thưa ε = 0,1, giữ W_{ii} = 1 và không đặt κ riêng. Bán kính 1.000 m dùng để trích mạng đường. Tại σ = 626,83 m, điều kiện W_{ij} ≥ 0,1 tương đương chặn khoảng cách d ≤ 951,17 m, giúp loại bỏ liên kết xa và đưa W về dạng thưa. Với đồ thị vô hướng, W dùng để dựng Laplacian chuẩn hóa L = I_{N} − D^{−1/2} W D^{−1/2} (D_{ii} = ∑_{j} W_{ij}); còn với đồ thị có hướng như DCRNN cần hai ma trận chuyển bước ngẫu nhiên D_{O}^{−1}W và D_{I}^{−1}W^{T} [1]."
    )

    b2.add_heading("Trích xuất đồ thị cụm Ngã tư Hàng Xanh (20 nút, 37 cung)", level=3)
    b2.add_p(
        "Sử dụng OSMnx (Boeing [5]) tại tâm Ngã tư Hàng Xanh (10.8012°N, 106.7114°E) với bán kính R = 1.000 m, mạng lưới trích xuất bao phủ 6 trục đường chính gồm Xô Viết Nghệ Tĩnh, Đinh Bộ Lĩnh, Bạch Đằng, Điện Biên Phủ, Nguyễn Gia Trí (D2) và Ung Văn Khiêm, đi qua các công trình giao thông như Cầu vượt Hàng Xanh, Cầu Đinh Bộ Lĩnh, Cầu Sơn và Cầu Văn Thánh 1. Sau khi lọc cấp đường chính, gộp cụm giao lộ theo ngưỡng 30 m và 65 m cùng rút gọn các đoạn tách đôi, đồ thị G_{HX} thu được 20 nút (HX_01–HX_20) và 37 cung có hướng (E_01–E_37) như trình bày tại Bảng 2.2 và Hình 2.1."
    )

    b2.add_figure(FIG_2_1, "Hình 2.1: Đồ thị có hướng Ngã tư Hàng Xanh (20 nút, 37 cung) và ma trận trọng số Gaussian W (σ = 626,83 m, 33,8% khác 0)", width_in=5.95)

    b2.add_table(
        "Bảng 2.2: Danh mục 20 nút giao trọng điểm cụm Ngã tư Hàng Xanh trích xuất từ OpenStreetMap",
        ["Mã nút", "Tọa độ (Lat, Lon)", "Các trục đường giao cắt chính", "Bậc (Vào/Ra)", "Cách tâm (m)"],
        [
            ["HX_01", "10.801603, 106.711366", "Điện Biên Phủ, Bạch Đằng, XVNT, Cầu Sơn", "4 / 5", "44,7"],
            ["HX_02", "10.801380, 106.713300", "Cầu vượt Hàng Xanh, Điện Biên Phủ", "3 / 3", "208,8"],
            ["HX_03", "10.801059, 106.709259", "Đinh Bộ Lĩnh, Điện Biên Phủ, Cầu vượt Hàng Xanh", "4 / 3", "234,7"],
            ["HX_04", "10.802984, 106.709374", "Đinh Bộ Lĩnh / Cầu Đinh Bộ Lĩnh, Bạch Đằng", "3 / 3", "296,7"],
            ["HX_05", "10.797919, 106.710895", "Xô Viết Nghệ Tĩnh", "2 / 2", "367,1"],
            ["HX_06", "10.803061, 106.708427", "Bạch Đằng", "2 / 2", "384,8"],
            ["HX_07", "10.801015, 106.715132", "Nguyễn Gia Trí, Điện Biên Phủ", "2 / 2", "408,7"],
            ["HX_08", "10.800665, 106.715680", "Điện Biên Phủ, Cầu Văn Thánh 1", "2 / 2", "471,8"],
            ["HX_09", "10.800225, 106.716685", "Điện Biên Phủ, Cầu Văn Thánh 1", "2 / 2", "588,0"],
            ["HX_10", "10.804326, 106.715886", "Nguyễn Gia Trí", "2 / 2", "600,2"],
            ["HX_11", "10.806824, 106.711564", "Cầu Sơn / Xô Viết Nghệ Tĩnh", "1 / 1", "622,4"],
            ["HX_12", "10.795451, 106.709931", "Xô Viết Nghệ Tĩnh", "2 / 2", "655,9"],
            ["HX_13", "10.803327, 106.704822", "Bạch Đằng", "1 / 1", "756,9"],
            ["HX_14", "10.808347, 106.709284", "Đinh Bộ Lĩnh / Cầu Đinh Bộ Lĩnh (cửa ngõ đi vào)", "0 / 1", "823,8"],
            ["HX_15", "10.807596, 106.716359", "Nguyễn Gia Trí, Ung Văn Khiêm", "2 / 1", "891,5"],
            ["HX_16", "10.797312, 106.704242", "Điện Biên Phủ", "1 / 1", "893,1"],
            ["HX_17", "10.793405, 106.708020", "Xô Viết Nghệ Tĩnh", "1 / 2", "938,2"],
            ["HX_18", "10.809741, 106.712401", "Xô Viết Nghệ Tĩnh, Ung Văn Khiêm", "1 / 1", "951,1"],
            ["HX_19", "10.798529, 106.719770", "Điện Biên Phủ", "1 / 1", "961,9"],
            ["HX_20", "10.792216, 106.706729", "Xô Viết Nghệ Tĩnh (nút biên hướng Thị Nghè)", "1 / 0", "1.117,4"],
        ],
        [0.72, 1.50, 2.50, 0.80, 0.78],
        font_pt=8.5,
    )

    b2.add_p(
        "Ma trận trọng số W kích thước 20 × 20 của cụm Hàng Xanh có 135/400 ô khác 0 (mật độ 33,8%, độ thưa 66,2%) và phản ánh rõ tính bất đối xứng theo chiều đường, chẳng hạn W[HX_01, HX_02] = 0,8987 khác W[HX_02, HX_01] = 0,8742 do chênh lệch chiều dài hai chiều giữa tâm Hàng Xanh và chân cầu vượt. Nút biên HX_20 ở 1.117,4 m được giữ lại để duy trì kết nối trục Xô Viết Nghệ Tĩnh về hướng Cầu Thị Nghè. Khối 5 × 5 gồm 5 nút trung tâm đầu tiên của ma trận W:"
    )
    b2.add_matrix_table(
        ["Nút", "HX_01", "HX_02", "HX_03", "HX_04", "HX_05"],
        [
            ["HX_01", "1,0000", "0,8987", "0,8651", "0,7212", "0,6215"],
            ["HX_02", "0,8742", "1,0000", "0,5719", "0,4145", "0,3276"],
            ["HX_03", "0,8611", "0,6010", "1,0000", "0,3991", "0,3139"],
            ["HX_04", "0,7209", "0,4458", "0,9018", "1,0000", "0,2036"],
            ["HX_05", "0,6205", "0,3551", "0,3172", "0,2032", "1,0000"],
        ],
        [0.95, 0.95, 0.95, 0.95, 0.95, 0.95],
        font_pt=9.5,
    )
    b2.add_p(
        "Ma trận Gaussian của Hàng Xanh dùng để minh họa cấu trúc không gian và có thể làm đầu vào cho nghiên cứu dự báo tại TP.HCM. Benchmark tương đồng trên dữ liệu Mỹ dùng ma trận kề riêng của từng bộ cảm biến."
    )

    # --- 2.4 ---
    b2.add_heading("Cơ sở toán học tìm kiếm láng giềng quy mô lớn (KNN, LSH và ANN FAISS)", level=2)

    b2.add_heading("Phát biểu bài toán trên vector cửa sổ trượt và Exact KNN vét cạn", level=3)
    b2.add_p(
        "Gọi sᵢ(t) là vận tốc trung bình 5 phút (mph) của cảm biến vᵢ tại mốc t với bước lưới Δ = 5 phút. Vector cửa sổ trượt độ dài w = 12 bước (trải dài 55 phút từ mốc đầu đến mốc cuối, đại diện 60 phút quan sát trong không gian R¹²) kết thúc tại t được định nghĩa:"
    )
    b2.add_equation("x_{i,t} = (s_{i}(t − 11Δ), s_{i}(t − 10Δ), ..., s_{i}(t − Δ), s_{i}(t)) ∈ R^{12}", "(2.8)")
    b2.add_p(
        "Cửa sổ hợp lệ phải chứa đủ 12 giá trị không rỗng, trải đúng 55 phút (nhằm loại các cửa sổ bắc qua khoảng hở DST trên PEMS-BAY) và không chứa giá trị 0.0 trên bản thô. Ở bước trượt 12 (không chồng lấn), METR-LA tạo 523.899 vector và PEMS-BAY tạo 1.410.954 vector; ở bước trượt 1, quy mô đạt 6.275.355 vector trên METR-LA và 16.924.298 vector trên PEMS-BAY. Đề tài chọn khoảng cách Euclid ||x − q||_{2} trên vận tốc gốc thay vì Cosine vì giá trị tuyệt đối của vận tốc (như 20 mph khi kẹt xe so với 65 mph khi thông thoáng) phân biệt trực tiếp trạng thái giao thông."
    )
    b2.add_p(
        "Thuật toán Exact KNN quét toàn bộ N vector trong tập chỉ mục D cho mỗi truy vấn q, đảm bảo Recall bằng 1,0 nhưng có chi phí tuyến tính T_{exact} = O(N · d + N log k) cho mỗi truy vấn và O(N^{2} · d) khi nối toàn cặp. Về số học dấu phẩy động, FAISS IndexFlatL2 tính khoảng cách bằng nhân ma trận BLAS qua khai triển ||x − q||^{2} = ||x||^{2} + ||q||^{2} − 2x^{T}q ở chuẩn float32. Cách khai triển này dễ gặp sai số triệt tiêu số học δ ≈ ε_{fp32} · ||x||^{2} (ε_{fp32} ≈ 6×10^{−8}): với vận tốc trung bình khoảng 58 mph trên 12 chiều, ||x||^{2} ≈ 4×10^{4} cho δ ≈ 2,4×10^{−3} mph^{2}, tương đương sai số khoảng cách ở mức 10^{−3} mph (và tới √δ ≈ 0,05 mph với cặp điểm rất gần), làm IndexFlatL2 đơn thuần chỉ đạt Recall@10 = 0,995 trên PEMS-BAY 1,41M. Để khắc phục, đề tài tính chuẩn đối chứng bằng vét cạn float64, trừ vector trung bình μ trước khi lập chỉ mục FAISS (giảm ||x||^{2} mà bảo toàn khoảng cách Euclid) và tinh lọc lại 4k ứng viên đầu bằng float64."
    )

    b2.add_heading("Băm nhạy cảm vị trí (LSH) và đặc tả Spark BucketedRandomProjectionLSH", level=3)
    b2.add_p(
        "Theo Indyk và Motwani [3], họ hàm băm H = {h: R^{d} → U} là (r_{1}, r_{2}, p_{1}, p_{2})-nhạy cảm (r_{1} < r_{2}, p_{1} > p_{2}) nếu mọi cặp thỏa ||x − y|| ≤ r_{1} có xác suất đụng độ Pr[h(x) = h(y)] ≥ p_{1}, còn mọi cặp ||x − y|| ≥ r_{2} có xác suất đụng độ không quá p_{2}. Để tách rõ điểm gần và điểm xa, LSH ghép K hàm băm thành một khóa (khuếch đại AND, xác suất p^{K}) và dùng L bảng băm độc lập (khuếch đại OR, Gionis và cộng sự [11]):"
    )
    b2.add_equation("P_{cand}(p) = 1 − (1 − p^{K})^{L}", "(2.9)")
    b2.add_p(
        "Với ρ = ln(1/p_{1}) / ln(1/p_{2}) < 1, K = log_{1/p₂}(N) và L = N^{ρ}, bài toán láng giềng gần đúng (c, r) đạt độ phức tạp truy vấn dưới tuyến tính O(d · N^{ρ} · log_{1/p₂}(N)) trên họ chiếu ngẫu nhiên p-ổn định cho khoảng cách Euclid (Datar và cộng sự [12]):"
    )
    b2.add_equation("h_{a,b}(x) = floor((a^{T}x + b) / r),   a ~ N(0, I_{d}),  b ~ U[0, r)", "(2.10)")
    b2.add_p(
        "Vì phân phối chuẩn là 2-ổn định, hiệu hình chiếu a^{T}x − a^{T}y ~ D · Z với D = ||x − y|| và Z ~ N(0, 1). Xác suất đụng độ p(D) giảm đơn điệu theo khoảng cách D:"
    )
    b2.add_equation("p(D) = 1 − 2·Φ(−r/D) − [2 / (√(2π)·(r/D))] · (1 − exp(−(r/D)^{2} / 2))", "(2.11)")
    b2.add_p(
        "Trong khi đó, SimHash của Charikar [13] dùng siêu phẳng ngẫu nhiên h_{a}(x) = sign(a^{T}x) với xác suất đụng độ 1 − θ(x, y)/π cho độ đo Cosine, có thể quy về LSH Euclid trên vector đơn vị nhờ đẳng thức ||x̂ − q̂||_{2}^{2} = 2 − 2cosθ. Trên Spark MLlib, lớp BucketedRandomProjectionLSH (BRP) khác với công thức gốc của Datar ở hai điểm chính. Thứ nhất, vector chiếu được chuẩn hóa về độ dài đơn vị v_{j} = g_{j} / ||g_{j}|| và bỏ độ lệch b, khiến phương sai hiệu hình chiếu giảm xuống D^{2}/d (tham số bucketLength r tương đương r√d trong Datar). Thứ hai, Spark BRP chỉ dùng khuếch đại OR (K = 1) trên L bảng băm; khi thiếu khuếch đại AND ở số chiều thấp (d = 12), xác suất P_{cand}(D) = 1 − (1 − p(D))^{L} tăng nhanh cho cả điểm gần lẫn điểm xa. Ngoài ra, truy vấn đơn trên Spark khởi tạo một Spark job cho từng điểm nên chỉ phù hợp phép nối theo lô hơn là truy vấn trực tuyến."
    )

    b2.add_heading("Kiến trúc ANN FAISS: phân vùng Voronoi (IVF-PQ) và đồ thị HNSW", level=3)
    b2.add_p(
        "Thư viện FAISS (Johnson và cộng sự [4]) phục vụ truy vấn vector quy mô hàng triệu đến hàng tỷ phần tử trên một nút tính toán dựa trên hai họ chỉ mục chính là phân vùng Voronoi (IVF-Flat, IVF-PQ) và đồ thị phân cấp (HNSW)."
    )
    b2.add_p(
        "Ở họ phân vùng Voronoi, bước IVF dùng k-means chia không gian R^{d} thành nlist ô quanh các tâm cụm; khi truy vấn, hệ thống chỉ duyệt nprobe ≪ nlist ô gần nhất (biến thể IVF-Flat lưu nguyên vector float32 trong từng ô). Bước nén PQ tiếp tục chia vector d chiều thành m đoạn con d/m chiều và lượng tử hóa mỗi đoạn theo từ điển 2^{b} tâm (b = 8 bit), rút dung lượng từ 4d byte xuống còn m byte mỗi vector và ước lượng nhanh khoảng cách qua bảng tra ADC."
    )
    b2.add_p(
        "Ở cấu trúc đồ thị HNSW (Malkov và Yashunin [14]), các vector được tổ chức thành nhiều tầng đồ thị lồng nhau G_{0} ⊇ G_{1} ⊇ ... ⊇ G_{max}, với tầng cao nhất của mỗi phần tử lấy mẫu theo phân phối cấp số nhân l = floor(−ln(U) / ln(M)), U ~ U(0, 1). Quá trình tìm kiếm duyệt tham lam từ tầng đỉnh xuống tầng đáy G_{0} rồi chạy tìm kiếm chùm theo độ rộng efSearch ≥ k."
    )
    b2.add_p(
        "HNSW cho độ phức tạp truy vấn thực nghiệm xấp xỉ O(log N) và lập chỉ mục O(N log N). Bộ nhớ tầng 0 của IndexHNSWFlat vào khoảng N · (4d + 8M) byte cộng thêm khoảng 5% cho các tầng trên; với d = 12 và M = 32, mỗi vector chiếm khoảng 304 byte ở tầng 0. Các tham số M và efConstruction quyết định chất lượng đồ thị khi dựng chỉ mục, trong khi efSearch cho phép điều chỉnh trực tiếp sự đánh đổi giữa độ chính xác và độ trễ ngay lúc truy vấn."
    )
    b2.add_p(
        "Theo ANN-Benchmarks (Aumüller và cộng sự [15]), Recall@k tính theo khoảng cách để chấp nhận các vector đồng khoảng cách. Nhóm dùng ngưỡng d*_{k}(q) + ε với ε = 10^{−3}, trong đó d*_{k}(q) lấy từ vét cạn float64. Mỗi lượt ghi thời gian dựng, dung lượng chỉ mục, tỷ lệ ứng viên và độ trễ truy vấn (trung bình, p50, p95). Các mức tăng tốc chính dùng trung vị của độ trễ trung bình qua các lượt lặp. Thời gian dựng và kích thước chỉ mục được báo riêng."
    )

    b2.add_table(
        "Bảng 2.3: So sánh lý thuyết giữa Exact KNN, Spark BRP-LSH, FAISS IVF-PQ và FAISS HNSW",
        ["Tiêu chí", "Exact KNN (vét cạn)", "Spark BRP-LSH", "FAISS IVF-PQ", "FAISS HNSW"],
        [
            ["Chi phí truy vấn", "Quét N vector", "Lọc ứng viên rồi tính L2", "So tâm rồi quét mã PQ", "Duyệt đồ thị đa tầng"],
            ["Lập chỉ mục", "Nạp vector", "Tính L phép chiếu", "Huấn luyện IVF và PQ", "Chèn nút, nối láng giềng"],
            ["Bộ nhớ chỉ mục", "4Nd byte (fp32, tinh lọc fp64)", "Vector + L giá trị băm (phân tán)", "≈ N(m + 8) byte (mã PQ + ID)", "≈ N(4d + 8M) byte"],
            ["Chất lượng", "Recall đo được 1,0000", "Phụ thuộc độ rộng thùng và L", "Phụ thuộc số ô và sai số PQ", "Phụ thuộc M, efC, efS"],
            ["Vai trò trong đề tài", "Đối chứng độ trễ", "So sánh kiểu băm", "Giảm dung lượng chỉ mục", "Ưu tiên độ trễ thấp"],
        ],
        [1.30, 1.15, 1.35, 1.30, 1.20],
        font_pt=8.5,
    )

    b2.add_heading("Cơ sở chọn phương pháp theo đặc trưng dữ liệu và ngân sách bộ nhớ", level=3)
    b2.add_p(
        "Đề tài truy vấn vector vận tốc 12 hoặc 24 chiều theo khoảng cách Euclid. Exact KNN dùng làm chuẩn Recall. Ở lượt mở rộng, tập chỉ mục có 473.368 vector METR-LA hoặc 1.241.754 vector PEMS-BAY. Lượt chịu tải ở bước trượt 1 có đến 16.924.098 vector chỉ mục PEMS-BAY. Lợi ích của nén và mức chi phí duyệt ứng viên thay đổi theo quy mô, nên Chương 3 đối chiếu đồng thời Recall@10, độ trễ và bộ nhớ trong từng lượt."
    )
    b2.add_p(
        "Với IVF, bước huấn luyện chạy k-means trên một tập mẫu để tìm nlist tâm cụm c_{1}, ..., c_{nlist} bằng cách cực tiểu hóa tổng bình phương khoảng cách từ mỗi vector đến tâm gần nhất:"
    )
    b2.add_equation("J = ∑_{i=1}^{N} min_{1≤j≤nlist} ||x_{i} − c_{j}||_{2}^{2}", "(2.12)")
    b2.add_p(
        "Khi truy vấn, FAISS so q với nlist tâm rồi quét nprobe ô gần nhất. Nếu các ô có kích thước xấp xỉ N/nlist thì số phép tính khoảng cách thực cho mỗi truy vấn xấp xỉ:"
    )
    b2.add_equation("C_{IVF} ≈ nlist · d + (nprobe / nlist) · N · d", "(2.13)")
    b2.add_p(
        "Hai thành phần của (2.13) thay đổi ngược chiều theo nlist: tăng nlist làm bước so tâm đắt hơn nhưng mỗi ô nhỏ hơn. Giá trị cân bằng hai thành phần là nlist cỡ √N, và đề tài đặt nlist = 1114 cho 1.241.754 vector (√N ≈ 1.114) và nlist = 688 cho 473.368 vector (√N ≈ 688). Do ô Voronoi có biên cứng, láng giềng thật của q có thể nằm ở ô kề bên không được duyệt; đây là nguồn sai sót chính của IVF-Flat, và nprobe lớn hơn là cách giảm sai sót đó với chi phí tăng tuyến tính theo nprobe."
    )
    b2.add_p(
        "Ở IVF-PQ, vector d chiều được chia thành m đoạn, mỗi đoạn d/m chiều có một từ điển riêng gồm 2^{b} tâm (b = 8 nên mỗi đoạn mã hóa bằng 1 byte). Sai số lượng tử hóa trung bình trên tập vector là:"
    )
    b2.add_equation("E_{PQ} = (1/N) ∑_{i=1}^{N} ||x_{i} − q(x_{i})||_{2}^{2}", "(2.14)")
    b2.add_p(
        "Trong đó q(x) ghép m mã con, mỗi mã là tâm gần nhất trong từ điển của đoạn tương ứng."
    )
    b2.add_p(
        "Khoảng cách bất đối xứng (ADC) giữa truy vấn q chưa nén và vector y đã nén được tính bằng cách dựng trước cho mỗi truy vấn một bảng m × 2^{b} khoảng cách từng đoạn, sau đó mỗi vector chỉ cần m phép tra bảng rồi cộng lại. Biến thể IVFADC mã hóa phần dư x − c_{j(x)} thay vì x, nên từ điển phải biểu diễn một phân bố hẹp hơn và sai số nhỏ hơn. Cấu hình m = 4 của đề tài cho mã 4 byte, nghĩa là mỗi đoạn phải biểu diễn 3 chiều ở d = 12 và 6 chiều ở d = 24 chỉ bằng 256 tâm. Với d = 24, mỗi từ điển 256 tâm phải phủ một không gian 6 chiều, nên sai số E_{PQ} lớn hơn đáng kể so với d = 12. Ảnh hưởng của cấu hình này được kiểm tra ở Chương 3. Trên PEMS-BAY với nprobe = 16, Recall@10 đạt 0,5950 ở 12 chiều và 0,3750 ở 24 chiều (Bảng 3.14 và 3.15)."
    )
    b2.add_p(
        "Đối với HNSW [14], một vector mới được gán mức l theo công thức ở trên, sao cho xác suất một phần tử có mức không nhỏ hơn l giảm theo cấp số nhân và số tầng tăng chậm, xấp xỉ log_{M} N. Quá trình chèn gồm hai giai đoạn. Từ tầng đỉnh xuống tầng l + 1, thuật toán duyệt tham lam với ef = 1 để tìm điểm vào gần vector mới nhất. Từ tầng l xuống tầng 0, thuật toán tìm efConstruction ứng viên gần nhất, chọn M láng giềng bằng heuristic ưu tiên các cạnh theo nhiều hướng khác nhau, rồi nối hai chiều. Mỗi nút giữ tối đa M_{max0} = 2M liên kết ở tầng 0 và M liên kết ở các tầng trên, nên phần liên kết ở tầng 0 tốn 2M × 4 = 8M byte mỗi vector, đúng với số hạng 8M trong Bảng 2.3. Khi tìm kiếm, efSearch là kích thước danh sách ứng viên ở tầng 0 và phải không nhỏ hơn k."
    )
    b2.add_p(
        "Từ các công thức trên có thể ước tính trước dung lượng chỉ mục mà không cần dựng. Bảng 2.4 liệt kê số byte mỗi vector, trong đó ID chiếm 8 byte (int64). Phần tâm cụm và từ điển PQ chỉ thêm vài trăm KiB nên không đổi kết luận. Với N = 1.241.754 và d = 12, công thức cho Exact Flat 56,84 MiB, IVF-Flat 66,37 MiB, IVF-PQ 14,27 MiB và HNSW (M = 32, cộng 5% cho các tầng trên) khoảng 378 MiB. Số đo ở Chương 3 lần lượt là 56,84; 66,38; 14,28 và 379,13 MiB, sai khác dưới 0,5%, nên công thức đủ tin cậy để dự toán bộ nhớ khi mở rộng."
    )
    b2.add_table(
        "Bảng 2.4: Số byte mỗi vector theo công thức của từng loại chỉ mục",
        ["Chỉ mục", "Công thức (byte/vector)", "d = 12", "d = 24"],
        [
            ["Exact Flat (fp32)", "4d", "48", "96"],
            ["IVF-Flat", "4d + 8", "56", "104"],
            ["IVF-PQ (m = 4, b = 8)", "m + 8", "12", "12"],
            ["HNSW Flat (M = 32), tầng 0", "4d + 8M", "304", "352"],
        ],
        [1.9, 1.9, 1.1, 1.1],
        font_pt=9,
    )
    b2.add_p(
        "Bảng 2.5 tóm tắt các siêu tham số của bốn phương pháp và hướng tác động của chúng. Hầu hết tham số chỉ đổi được một trong ba đại lượng (Recall, độ trễ, bộ nhớ) mà không đổi hai đại lượng còn lại, nên các thí nghiệm ở Chương 3 quét từng tham số riêng lẻ để tách tác động của chúng."
    )
    b2.add_table(
        "Bảng 2.5: Siêu tham số chính và tác động khi tăng giá trị",
        ["Tham số", "Phương pháp", "Tác động khi tăng", "Chi phí phải trả"],
        [
            ["M", "HNSW", "Đồ thị dày hơn, Recall cao hơn", "Bộ nhớ tăng 8 byte mỗi vector cho mỗi đơn vị M, dựng chậm hơn"],
            ["efConstruction", "HNSW", "Chất lượng đồ thị tốt hơn", "Thời gian dựng chỉ mục tăng"],
            ["efSearch", "HNSW", "Recall cao hơn", "Độ trễ truy vấn tăng"],
            ["nlist", "IVF-Flat, IVF-PQ", "Ô nhỏ hơn, mỗi ô ít vector hơn", "Bước so tâm đắt hơn, nhiều ô biên hơn"],
            ["nprobe", "IVF-Flat, IVF-PQ", "Ít bỏ sót láng giềng ở ô kề", "Độ trễ tăng tuyến tính theo nprobe"],
            ["m, b", "IVF-PQ", "Sai số E_{PQ} giảm, Recall cao hơn", "Mã dài hơn, bảng tra ADC lớn hơn"],
            ["bucketLength r, L", "Spark BRP-LSH", "Xác suất đụng độ tăng, Recall cao hơn", "Tỷ lệ ứng viên γ tăng, gần như vét cạn"],
        ],
        [1.2, 1.2, 2.0, 2.3],
        font_pt=8.5,
    )
    b2.add_p(
        "Tổng hợp lại, ba nhóm phương pháp ANN có ba kiểu lỗi khác nhau: LSH bỏ sót do bảng băm thưa hoặc phải mở rộng ứng viên quá mức, IVF bỏ sót do biên ô Voronoi, PQ sai do lượng tử hóa, còn HNSW bỏ sót khi tìm kiếm chùm kẹt ở cực trị cục bộ của đồ thị. Khác biệt này giải thích vì sao Recall không thể so sánh đơn lẻ mà phải đặt cạnh độ trễ và bộ nhớ, và là cơ sở để Chương 3 đo cả ba đại lượng trên cùng một tập truy vấn."
    )

    # --- 2.5 ---
    b2.add_heading("Yêu cầu đồng bộ dữ liệu cho mô hình hồi quy tác động thời tiết (OLS)", level=2)
    b2.add_p(
        "Trong hướng mở rộng đánh giá ảnh hưởng của yếu tố khí tượng (lượng mưa, độ ẩm, tốc độ gió và khung giờ cao điểm) lên vận tốc lưu thông y, mô hình hồi quy tuyến tính OLS biểu diễn quan hệ y = Xβ + ε và ước lượng tham số bằng cực tiểu hóa tổng bình phương phần dư SSE = ||y − Xβ||₂²:"
    )
    b2.add_equation("β̂ = (X^{T}X)^{−1} X^{T}y,   R^{2} = 1 − ∑(y_{i} − ŷ_{i})^{2} / ∑(y_{i} − ȳ)^{2}", "(2.15)")
    b2.add_p("Công thức ma trận nghịch đảo áp dụng khi X có hạng cột đầy đủ. Các hệ số OLS mô tả liên hệ có điều kiện theo biến trong mô hình. Suy luận nhân quả cần thiết kế nghiên cứu và giả định bổ sung.")
    b2.add_p(
        "Để ước lượng hồi quy giao thông - thời tiết có giá trị thực nghiệm, dữ liệu đầu vào cần đồng bộ đồng thời bốn yếu tố: cùng khu vực địa lý, cùng khoảng thời gian quan sát, thống nhất quy ước múi giờ (như UTC+7 cho TP.HCM và xử lý khoảng hở DST nếu có) và cùng tần suất lấy mẫu (tổng hợp chuỗi 5 phút sang theo giờ). Do hai bộ dữ liệu vận tốc chuẩn thu thập tại Mỹ (2012 và 2017) khác hoàn toàn không gian và thời điểm với dữ liệu Open-Meteo tại TP.HCM (2026), phạm vi đề tài sử dụng Open-Meteo làm lớp bối cảnh khí tượng GIS cho đồ thị Hàng Xanh, còn mô hình OLS ở phương trình (2.15) là khung phương pháp cho giai đoạn bổ sung dữ liệu vận tốc thực tế tại TP.HCM."
    )

    # ==========================================================================
    # F. CHƯƠNG 3. TRIỂN KHAI HỆ THỐNG, THỰC NGHIỆM VÀ ĐÁNH GIÁ
    # ==========================================================================
    b3 = SectionBuilder(doc, anchor_c3)
    b3.add_p(
        "Chương 3 trình bày dữ liệu thực nghiệm, cấu hình môi trường, kết quả tinh chỉnh Apache Spark và phân tích bốn kịch bản thử nghiệm cùng giao diện Web Dashboard của hệ thống."
    )

    # --- 3.1 ---
    b3.add_heading("Mô tả dữ liệu đa nguồn và hạ tầng triển khai", level=2)

    b3.add_heading("Tổng hợp quy mô và chuẩn hóa lưu trữ 4 nguồn dữ liệu", level=3)
    b3.add_p(
        "Hệ thống làm việc với bốn nguồn dữ liệu đã được chuẩn hóa về lược đồ và hệ tọa độ. Bảng 3.1 tổng hợp quy mô, dung lượng trước và sau khi chuyển sang Apache Parquet nén Snappy phân vùng theo tháng, cùng vai trò của từng nguồn trong thực nghiệm."
    )
    b3.add_table(
        "Bảng 3.1: Thống kê quy mô, cấu trúc lưu trữ và vai trò 4 nguồn dữ liệu thực nghiệm",
        ["Nguồn dữ liệu", "Số lượng và mốc thời gian", "Dung lượng CSV sang Parquet", "Đặc tả kỹ thuật và vai trò thực nghiệm"],
        [
            ["METR-LA (Los Angeles)", "207 cảm biến × 34.272 mốc (03–06/2012) = 7.094.304 dòng", "69,4 MiB sang 9,8 MiB (giảm 7,1×, 4 phân vùng)", "Lưới 5 phút liên tục; TIMESTAMP_NTZ; có 575.302 ô 0.0 (8,11%) phục vụ Kịch bản 1 và 3 (6,28M vector, bước trượt 1)"],
            ["PEMS-BAY (San Francisco Bay)", "325 cảm biến × 52.116 mốc (01–06/2017) = 16.937.700 dòng", "81,8 MiB sang 25,4 MiB (giảm 3,2×, 6 phân vùng)", "Lưới 5 phút (khuyết 1 giờ DST 12/03/2017); phục vụ Kịch bản 1, 2 (1M–17M dòng) và 3 (16,92M vector, bước trượt 1)"],
            ["Đồ thị Hàng Xanh (OSMnx)", "20 nút (HX_01–HX_20), 37 cung đường (12,707 km có hướng)", "CSV/GraphML (400 ô ma trận W)", "Hệ chiếu UTM 48N; 14 cặp hai chiều và 9 cung một chiều; σ = 626,83 m; phục vụ Kịch bản 4 và Web Dashboard"],
            ["Khí tượng Open-Meteo (TP.HCM)", "90 ngày (16/08–13/11/2026) × 24h = 2.160 bản ghi", "CSV 2.160 dòng (4 biến khí tượng)", "Múi giờ Asia/Ho_Chi_Minh; 898 giờ có mưa; sử dụng làm lớp bối cảnh khí tượng GIS ở Kịch bản 4"],
        ],
        [1.20, 1.65, 1.35, 2.10],
        font_pt=8.3,
    )

    b3.add_heading("Kiểm định môi trường và tinh chỉnh cấu hình Spark", level=3)
    b3.add_p(
        "Kịch bản Pandas và PySpark (lượt 2befd6f5) chạy trên aarch64, 4 CPU logic, 3,82 GiB RAM, Java 11 và PySpark 3.5.9. Lượt Spark Tuning 4f0bc93b chạy trên VM Ubuntu x86_64, 6 vCPU và 7,75 GiB RAM. Lượt ANN toàn tập chạy sau khi VM nâng lên 15,62 GiB. Ba lượt ANN mở rộng chạy riêng trên Windows x86_64, 16 CPU logic, 15,69 GiB RAM và PySpark 3.5.10. Các lượt trên VM và máy Windows dùng Java 17. Không so trực tiếp thời gian giữa các cấu hình máy."
    )
    b3.add_p(
        "Kết quả tinh chỉnh Spark trên bốn mốc dữ liệu từ 1M đến 16,94M dòng PEMS-BAY (trung vị 3 lần lặp sau 1 lần khởi động, Bảng 3.2 và Hình 3.1) cho thấy cấu hình tinh chỉnh (48 phân hoạch shuffle, bật AQE với ngưỡng mục tiêu 16 MB, KryoSerializer và Arrow) cải thiện rõ cả thời gian lẫn bộ nhớ so với cấu hình cơ sở cố định 8 phân hoạch."
    )
    b3.add_table(
        "Bảng 3.2: Kết quả tinh chỉnh Spark qua 4 mốc quy mô dữ liệu PEMS-BAY",
        ["Mốc dữ liệu", "Tác vụ", "Spark mặc định (s / MiB)", "Cơ sở 8 phân hoạch (s / MiB)", "Tinh chỉnh 48 phân hoạch (s / MiB)", "So với cấu hình cơ sở"],
        [
            ["1.000.000", "groupby_sensor_hour", "0,67 s / 592 MiB", "0,63 s / 597 MiB", "0,66 s / 615 MiB", "0,95×, +3% RAM"],
            ["1.000.000", "rolling_mean_60min", "1,25 s / 1.440 MiB", "1,12 s / 1.169 MiB", "1,14 s / 1.292 MiB", "0,99×, +11% RAM"],
            ["1.000.000", "vectorize_windows", "1,56 s / 1.508 MiB", "1,61 s / 1.480 MiB", "1,56 s / 1.334 MiB", "1,03×, -10% RAM"],
            ["1.000.000", "export_windows", "3,23 s / 1.966 MiB", "3,45 s / 1.726 MiB", "3,24 s / 1.716 MiB", "1,06×, -1% RAM"],
            ["5.000.000", "groupby_sensor_hour", "1,00 s / 889 MiB", "0,86 s / 978 MiB", "0,94 s / 813 MiB", "0,92×, -17% RAM"],
            ["5.000.000", "rolling_mean_60min", "2,97 s / 2.056 MiB", "3,47 s / 1.596 MiB", "2,95 s / 1.997 MiB", "1,18× nhanh hơn"],
            ["5.000.000", "vectorize_windows", "5,05 s / 2.345 MiB", "5,48 s / 2.429 MiB", "5,04 s / 2.193 MiB", "1,09×, -10% RAM"],
            ["5.000.000", "export_windows", "13,04 s / 3.353 MiB", "14,31 s / 3.121 MiB", "13,23 s / 2.816 MiB", "1,08×, -10% RAM"],
            ["10.000.000", "groupby_sensor_hour", "0,98 s / 1.285 MiB", "0,96 s / 1.239 MiB", "1,05 s / 1.343 MiB", "0,92×, +8% RAM"],
            ["10.000.000", "rolling_mean_60min", "4,96 s / 2.972 MiB", "5,38 s / 2.326 MiB", "5,84 s / 2.092 MiB", "0,92×, -10% RAM"],
            ["10.000.000", "vectorize_windows", "7,30 s / 3.668 MiB", "9,24 s / 3.040 MiB", "8,38 s / 2.788 MiB", "1,10×, -8% RAM"],
            ["10.000.000", "export_windows", "22,84 s / 5.350 MiB", "27,60 s / 4.088 MiB", "22,69 s / 3.389 MiB", "1,22×, -17% RAM"],
            ["16.937.700", "groupby_sensor_hour", "1,30 s / 1.478 MiB", "1,32 s / 1.501 MiB", "1,26 s / 1.706 MiB", "1,05×, +14% RAM"],
            ["16.937.700", "rolling_mean_60min", "7,33 s / 3.489 MiB", "8,92 s / 2.970 MiB", "7,58 s / 2.038 MiB", "1,18×, -31% RAM"],
            ["16.937.700", "vectorize_windows", "11,50 s / 4.045 MiB", "15,00 s / 3.976 MiB", "12,22 s / 2.398 MiB", "1,23×, -40% RAM"],
            ["16.937.700", "export_windows", "40,71 s / 4.979 MiB", "47,75 s / 5.273 MiB", "36,00 s / 3.504 MiB", "1,33×, -34% RAM"],
        ],
        [0.82, 1.25, 1.05, 1.05, 1.08, 1.05],
        font_pt=8.0,
    )
    b3.add_figure(FIG_3_5, "Hình 3.1: So sánh thời gian thực thi (a) và đỉnh bộ nhớ RAM (b) tác vụ export_windows theo cấu hình tinh chỉnh Spark", width_in=6.1)

    b3.add_p(
        "Để chọn số phân hoạch shuffle phù hợp cho máy 6 vCPU, nhóm khảo sát bốn mức 24, 48, 96 và 200 trên toàn bộ 16,94M dòng PEMS-BAY (Bảng 3.3). Mức 48 (8 lần số lõi) đạt thời gian thấp nhất ở cả hai tác vụ nặng vectorize_windows (10,21 s) và export_windows (34,15 s), đồng thời giữ đỉnh RAM thấp nhất ở bước xuất dữ liệu (3.728 MiB)."
    )
    b3.add_table(
        "Bảng 3.3: Kết quả khảo sát số lượng shuffle partitions trên 16.937.700 dòng PEMS-BAY (trung vị 3 lần)",
        ["Số phân hoạch shuffle", "rolling_mean_60min (s / MiB)", "vectorize_windows (s / MiB)", "export_windows (s / MiB)", "Đánh giá lựa chọn"],
        [
            ["24 (4 × số lõi)", "7,53 s / 2.113 MiB", "12,16 s / 2.706 MiB", "36,74 s / 3.901 MiB", "Mỗi tác vụ còn lớn khi trộn 325 cảm biến"],
            ["48 (8 × số lõi, đã chọn)", "7,87 s / 2.045 MiB", "10,21 s / 2.643 MiB", "34,15 s / 3.728 MiB", "Nhanh và tốn ít RAM nhất ở bước vectorize và export"],
            ["96 (16 × số lõi)", "8,01 s / 2.095 MiB", "10,51 s / 2.574 MiB", "35,68 s / 3.812 MiB", "Tăng nhẹ chi phí lập lịch tác vụ"],
            ["200 (mặc định Spark)", "7,59 s / 2.274 MiB", "12,29 s / 3.042 MiB", "35,58 s / 4.244 MiB", "Tốn RAM cao nhất (+516 MiB khi export)"],
        ],
        [1.20, 1.35, 1.35, 1.35, 1.05],
        font_pt=8.2,
    )

    b3.add_p(
        "Thay đổi tạo khác biệt lớn nhất về bộ nhớ nằm ở cách đưa ma trận vector cửa sổ trượt từ Spark về Python (Bảng 3.4). Ở bước trượt 1, thu hồi trực tiếp cột mảng sang DataFrame Pandas đẩy RAM lên 6.265 MiB với 6,28M vector METR-LA và gây tràn heap JVM trên 16,92M vector PEMS-BAY. Chuyển sang ghi 12 cột float32 ra tệp Parquet trung gian rồi đọc bằng PyArrow tách hoàn toàn dữ liệu khỏi heap JVM, hạ đỉnh RAM xuống 3.422 MiB trên METR-LA và xuất trọn 16,92M vector PEMS-BAY trong 51,4 s với 3.893 MiB RAM ở cấu hình driver 2 GB."
    )
    b3.add_table(
        "Bảng 3.4: So sánh các phương án chuyển vector cửa sổ trượt (bước trượt 1) từ Spark về Python Driver",
        ["Tập dữ liệu (Số vector)", "Phương án chuyển dữ liệu", "Driver RAM", "Thời gian (s)", "RAM đỉnh toàn tiến trình (MiB)", "RAM JVM (MiB)"],
        [
            ["METR-LA (6.275.355)", "Chuyển Pandas trên cột mảng (cách cũ)", "4g", "53,0 s", "6.265 MiB", "4.249 MiB"],
            ["METR-LA (6.275.355)", "Thu hồi Arrow trên cột mảng", "4g", "24,0 s", "5.921 MiB", "4.468 MiB"],
            ["METR-LA (6.275.355)", "Chuyển Pandas trên 12 cột float", "4g", "20,5 s", "4.914 MiB", "3.650 MiB"],
            ["METR-LA (6.275.355)", "Parquet trung gian + PyArrow (chọn)", "4g", "22,8 s", "3.422 MiB", "2.751 MiB"],
            ["PEMS-BAY (16.924.298)", "Chuyển Pandas trên cột mảng (cách cũ)", "4g", "Tràn Heap", "-", "-"],
            ["PEMS-BAY (16.924.298)", "Thu hồi Arrow trên cột mảng", "4g", "Lỗi Py4J", "-", "-"],
            ["PEMS-BAY (16.924.298)", "Parquet trung gian + PyArrow", "4g", "50,2 s", "4.836 MiB", "4.607 MiB"],
            ["PEMS-BAY (16.924.298)", "Parquet trung gian + PyArrow (chọn)", "2g", "51,4 s", "3.893 MiB", "2.517 MiB"],
        ],
        [1.30, 1.70, 0.70, 0.85, 0.90, 0.85],
        font_pt=8.2,
    )

    # --- 3.2 ---
    b3.add_heading("Kịch bản 1: Kiểm tra dữ liệu thô và tiền xử lý GIGO trên PySpark", level=2)

    b3.add_heading("Kết quả kiểm tra dữ liệu thô theo cảm biến và khung giờ", level=3)
    b3.add_p(
        "Kết quả kiểm tra trên toàn bộ 24.032.004 ô dữ liệu thô (Bảng 3.5 và Hình 3.2a) cho thấy sự chênh lệch rõ về chất lượng giữa hai bộ dữ liệu. PEMS-BAY đạt 99,9918% quan sát hợp lệ, chỉ gồm 521 ô 0.0 và 868 ngoại lai vượt 80 mph (tập trung nhiều lúc 05:00 với 281 ô và 14:00 với 141 ô). Trong khi đó, METR-LA chứa tới 575.302 ô giá trị 0.0, chiếm 8,1094% tổng số ô."
    )
    b3.add_table(
        "Bảng 3.5: Kết quả kiểm tra chất lượng GIGO trước tiền xử lý trên METR-LA và PEMS-BAY",
        ["Chỉ số kiểm tra", "METR-LA (207 cảm biến)", "PEMS-BAY (325 cảm biến)"],
        [
            ["Tổng số ô (mốc × cảm biến)", "7.094.304 (34.272 mốc)", "16.937.700 (52.116 mốc)"],
            ["Vận tốc hợp lệ (0 < speed ≤ 80 mph)", "6.519.002 (91,8906%)", "16.936.311 (99,9918%)"],
            ["Giá trị 0.0 (mất tín hiệu)", "575.302 (8,1094%)", "521 (0,0031%)"],
            ["Giá trị NaN / ±Inf tường minh", "0 (0,0000%)", "0 (0,0000%)"],
            ["Ngoại lai vật lý (< 0 hoặc > 80 mph)", "0 (0,0000%)", "868 (0,0051%)"],
            ["Miền vận tốc hợp lệ (Min / Trung vị / Max)", "0,33 / 63,22 / 70,00 mph", "3,00 / 65,30 / 80,00 mph"],
            ["Phân vị Q1 / Q3 / IQR (mph)", "57,125 / 66,500 / 9,375", "62,100 / 67,500 / 5,400"],
            ["Hàng rào IQR ([Q1−1,5·IQR; Q3+1,5·IQR])", "[43,0625; 80,5625] (781.075 điểm, 11,98%)", "[54,0000; 75,6000] (1.536.246 điểm, 9,07%)"],
        ],
        [2.30, 2.00, 2.00],
        font_pt=8.8,
    )
    b3.add_figure(FIG_3_1, "Hình 3.2: (a) Phân bố tỷ lệ 0.0 theo giờ trên METR-LA; (b) Lượng mưa hằng ngày trong 90 ngày tại Hàng Xanh (Open-Meteo)", width_in=6.2)

    b3.add_p(
        "Phân tích sâu theo cảm biến và khung giờ trên METR-LA cho thấy toàn bộ 207 cảm biến đều có ít nhất 6,27% ô bằng 0.0 (trung vị 6,97%), phản ánh các đợt mất tín hiệu đồng loạt trên toàn mạng. Theo thời gian trong ngày, tỷ lệ 0.0 cao nhất vào ban đêm và sáng sớm (10,45% lúc 00:00, duy trì 9,81–10,06% từ 06:00 đến 10:00) và giảm còn 3,96% lúc 20:00. Xét riêng từng điểm đo, có 34 cảm biến mất tín hiệu từ 10% trở lên và 8 cảm biến vượt 15% (Bảng 3.6). Riêng PEMS-BAY khuyết 1 giờ từ 01:55 đến 03:00 ngày 12/03/2017 do đổi giờ mùa hè (DST), buộc bước sinh cửa sổ trượt phải kiểm soát điều kiện khoảng thời gian 55 phút."
    )
    b3.add_table(
        "Bảng 3.6: Top 5 cảm biến có tỷ lệ giá trị 0.0 cao nhất trên METR-LA và đối chiếu PEMS-BAY",
        ["Tập dữ liệu", "Mã cảm biến", "Số ô giá trị 0.0", "Tỷ lệ 0.0 (%)", "Nhận xét"],
        [
            ["METR-LA", "718076", "6.890 / 34.272", "20,10%", "Tỷ lệ 0.0 cao nhất toàn mạng"],
            ["METR-LA", "716939", "6.464 / 34.272", "18,86%", "Mất tín hiệu kéo dài (~22,4 ngày tương đương)"],
            ["METR-LA", "760987", "5.532 / 34.272", "16,14%", "Thuộc nhóm 8 cảm biến có tỷ lệ ≥ 15%"],
            ["METR-LA", "716955", "5.374 / 34.272", "15,68%", "Thuộc nhóm 8 cảm biến có tỷ lệ ≥ 15%"],
            ["METR-LA", "769418", "5.349 / 34.272", "15,61%", "Thuộc nhóm 8 cảm biến có tỷ lệ ≥ 15%"],
            ["PEMS-BAY", "404370 / 404444 / 404461", "4 / 52.116", "0,0077%", "Mỗi cảm biến tối đa 4 ô 0.0, không có lỗi cục bộ kéo dài"],
        ],
        [0.90, 1.45, 1.15, 0.85, 1.95],
        font_pt=8.4,
    )

    b3.add_heading("Tác động của nhiễu 0.0 lên cửa sổ trượt và kết quả làm sạch GIGO", level=3)
    b3.add_p(
        "Trên dữ liệu thô METR-LA, loại bỏ các cửa sổ 60 phút chứa ít nhất một giá trị 0.0 làm số vector hợp lệ ở bước trượt 12 giảm 11,38% (từ 591.192 xuống 523.899 vector), còn ở bước trượt 1 giữ lại 6.275.355 cửa sổ. Quy trình làm sạch GIGO trên PySpark chuyển các điểm 0.0 và ngoại lai vượt 80 mph sang null, nội suy tuyến tính các khoảng thiếu tối đa 3 bước liên tiếp (15 phút) trên lưới 5 phút và loại bỏ các dòng không đủ điều kiện khôi phục ở biên chuỗi hoặc đoạn mất tín hiệu kéo dài (Bảng 3.7)."
    )
    b3.add_table(
        "Bảng 3.7: Kết quả quy trình làm sạch GIGO trên PySpark và kiểm tra lưới 5 phút",
        ["Chỉ số kiểm tra và làm sạch", "METR-LA (207 cảm biến)", "PEMS-BAY (325 cảm biến)", "Ghi chú kỹ thuật"],
        [
            ["Số dòng đầu vào / đầu ra sạch", "7.094.304 còn 6.543.256", "16.937.700 còn 16.937.179", "Đầu ra 0 null/NaN, 0 giá trị ≤ 0 hoặc > 80 mph"],
            ["Số điểm nội suy được (≤ 3 bước)", "24.254", "868", "PEMS-BAY gồm 521 điểm 0.0 và 347 ngoại lai > 80 mph"],
            ["Số dòng chưa khôi phục bị loại", "551.048 (đều là speed = 0)", "521 (đều là speed > 80 mph)", "Mất tín hiệu kéo dài hoặc nằm ở biên chuỗi"],
            ["Thời gian chạy GIGO PySpark", "37,717 s", "70,112 s", "Xuất Parquet phân vùng theo tháng nén Snappy"],
            ["Kiểm tra tính toàn vẹn lưới 5 phút", "0 trùng, 0 lệch lưới, 11.016 khoảng gián đoạn", "0 trùng, 0 lệch lưới, 393 khoảng gián đoạn", "METR-LA: 549.235 mốc thiếu nội bộ và 1.813 ngoài khoảng"],
            ["Nguồn gốc mốc thiếu nội bộ", "549.235 do dòng 0.0 bị loại", "3.900 DST và 521 ngoại lai bị loại", "DST 12/03/2017 trên PEMS-BAY gồm 12 mốc × 325 cảm biến"],
        ],
        [1.55, 1.45, 1.50, 1.80],
        font_pt=8.1,
    )
    b3.add_p(
        "Kiểm tra lưới thời gian trên toàn bộ 532 cảm biến cho thấy mặc dù tập sạch không còn giá trị vận tốc lỗi, việc loại bỏ 551.048 dòng ở METR-LA và 521 dòng ở PEMS-BAY vẫn để lại 11.016 khoảng gián đoạn trên METR-LA và 393 khoảng gián đoạn trên PEMS-BAY (bao gồm bước nhảy DST ngày 12/03/2017 từ 02:00 đến 02:55). Vì thế, điều kiện khoảng thời gian 55 phút giữa mốc cuối và mốc đầu ở bước tạo cửa sổ trượt 12 mốc vẫn cần duy trì trên bản sạch để không ghép nhầm qua khoảng hở."
    )

    # --- 3.3 ---
    b3.add_heading("Kịch bản 2: So sánh hiệu năng tính toán giữa Pandas và PySpark (1M–17M dòng)", level=2)
    b3.add_p(
        "Kịch bản 2 đo độc lập hiệu năng trên bốn mốc quy mô tăng dần theo thời gian của PEMS-BAY: 1M, 5M, 10M và 16.937.700 dòng. Số liệu là trung vị của 5 lần lặp sau 1 lần khởi động trên máy aarch64 (4 CPU logic, 3,82 GiB RAM; Spark chạy cục bộ đa lõi với driver 2 GB). Thời gian khởi tạo SparkSession (trung vị 3,08 s) được tách khỏi thời gian từng tác vụ; đỉnh bộ nhớ ghi nhận tổng RSS của cả tiến trình Python và JVM. Bảng 3.8 và các Hình 3.3–3.5 tổng hợp kết quả đo."
    )

    b3.add_table(
        "Bảng 3.8: So sánh thời gian thực thi, đỉnh RAM và hệ số tăng tốc giữa Pandas và PySpark trên PEMS-BAY",
        ["Số dòng", "Tác vụ", "Pandas (s)", "PySpark (s)", "Hệ số tăng tốc", "Pandas RAM (MiB)", "PySpark RAM (MiB)"],
        [
            ["1.000.000", "Đọc và quét", "0,016", "0,127", "0,12×", "228", "527"],
            ["1.000.000", "GroupBy cảm biến × giờ", "0,049", "0,192", "0,26×", "292", "655"],
            ["1.000.000", "Trung bình trượt 60 phút", "0,206", "0,374", "0,55×", "386", "827"],
            ["5.000.000", "Đọc và quét", "0,065", "0,123", "0,53×", "576", "527"],
            ["5.000.000", "GroupBy cảm biến × giờ", "0,210", "0,269", "0,78×", "773", "893"],
            ["5.000.000", "Trung bình trượt 60 phút", "1,134", "1,450", "0,78×", "1.123", "1.161"],
            ["10.000.000", "Đọc và quét", "0,125", "0,126", "0,99×", "839", "549"],
            ["10.000.000", "GroupBy cảm biến × giờ", "0,417", "0,298", "1,40×", "1.371", "993"],
            ["10.000.000", "Trung bình trượt 60 phút", "2,506", "2,435", "1,03×", "2.154", "1.638"],
            ["16.937.700", "Đọc và quét", "0,199", "0,155", "1,29×", "1.343", "566"],
            ["16.937.700", "GroupBy cảm biến × giờ", "0,837", "0,498", "1,68×", "2.450", "1.153"],
            ["16.937.700", "Trung bình trượt 60 phút", "Vượt RAM", "4,180", "-", "≥ 3.216,8", "2.185"],
        ],
        [0.85, 1.45, 0.72, 0.72, 0.68, 0.94, 0.94],
        font_pt=8.5,
    )
    b3.add_figure(FIG_3_2, "Hình 3.3: So sánh thời gian thực thi giữa Pandas và PySpark từ 1M đến 16,94M dòng", width_in=5.8)
    b3.add_figure(FIG_3_3, "Hình 3.4: So sánh đỉnh bộ nhớ RAM và điểm vượt giới hạn bộ nhớ của Pandas tại 16,94M dòng", width_in=5.8)
    b3.add_figure(FIG_3_4, "Hình 3.5: Hệ số tăng tốc (Pandas / PySpark) theo quy mô dữ liệu", width_in=5.8)

    b3.add_p(
        "Đường cong hiệu năng trên Hình 3.3–3.5 phân chia rõ ba giai đoạn theo quy mô dữ liệu."
    )
    b3.add_p(
        "Ở quy mô 1M–5M dòng, chi phí cố định của JVM và bộ lập lịch DAG chi phối PySpark. Tại mốc 1 triệu dòng, Pandas nhanh hơn từ 1,8× (trung bình trượt) đến 8,2× (đọc và quét: 0,016 s so với 0,127 s) và tiêu thụ ít RAM hơn (228–386 MiB so với 527–827 MiB) vì JVM chiếm sẵn khoảng 420–440 MiB bộ nhớ nền cùng khoảng 120 ms lập lịch mỗi tác vụ. Đến 5M dòng, khoảng cách thu hẹp đáng kể với hệ số tăng tốc từ 0,53× đến 0,78×."
    )
    b3.add_p(
        "Từ mốc 10 triệu dòng, PySpark bắt đầu vượt Pandas về cả tốc độ lẫn bộ nhớ ở các tác vụ xử lý nặng. Phép GroupBy chạy nhanh hơn 1,40× (0,298 s so với 0,417 s) và dùng 993 MiB RAM so với 1.371 MiB của Pandas; phép trung bình trượt nhanh hơn 1,03× (2,435 s so với 2,506 s) và giảm 516 MiB RAM."
    )
    b3.add_p(
        "Trong phép trung bình trượt 60 phút trên máy aarch64, RSS đỉnh của Pandas là 386, 1.123 và 2.154 MiB tại 1, 5 và 10 triệu dòng, tăng xấp xỉ 200 MiB mỗi triệu dòng trong khoảng này. Tại 16,94 triệu dòng, lượt 2befd6f5 chạm giới hạn đặt trước 3.200 MiB và ghi nhận đỉnh ít nhất 3.216,8 MiB. PySpark hoàn thành sau 4,180 s với 2.185 MiB RAM. Lượt 53585bbd ghi trạng thái killed. Điểm dừng phụ thuộc tác vụ, cấu hình máy và giới hạn đặt khi chạy."
    )
    b3.add_p(
        "Đối chiếu đầu ra giữa hai công cụ xác nhận số dòng và số nhóm trùng khớp hoàn toàn, tổng kiểm tra chỉ chênh ở chữ số thập phân thứ 13 (≤ 1,3×10⁻¹³). Với các tác vụ dưới 0,5 s, độ dao động giữa 5 lần chạy của PySpark lên tới 57% nhưng ổn định về khoảng 15% (PySpark) và 5% (Pandas) từ mốc 10M dòng trở đi; thử nghiệm trên cấu hình Spark tinh chỉnh làm thời gian GroupBy và trung bình trượt biến thiên trong khoảng 0,92–1,18× nên không làm thay đổi nhận định chung."
    )

    # --- 3.4 ---
    b3.add_heading("Kịch bản 3: Thực nghiệm tìm kiếm láng giềng (Exact KNN, LSH và ANN FAISS)", level=2)

    b3.add_heading("Thiết lập thực nghiệm và xử lý sai số triệt tiêu float32", level=3)
    b3.add_p(
        "Thử nghiệm tìm kiếm tương đồng sử dụng cửa sổ trượt w = 12 bước (60 phút), bước trượt 12 (không chồng lấn) ở giai đoạn sơ bộ, tìm k = 10 láng giềng gần nhất trên 200 truy vấn ngẫu nhiên tách khỏi tập chỉ mục với hạt giống cố định. Độ chính xác đo bằng Recall@10 theo khoảng cách với dung sai ε = 10⁻³ để không phạt các vector đồng khoảng cách. Phương thức truy vấn đơn của Spark LSH được đo trên 30 truy vấn đầu vì mỗi truy vấn kích hoạt một Spark job riêng; phương thức nối theo lô đo trên đủ 200 truy vấn theo ngưỡng khoảng cách phân vị 0,95 (ở loạt mở rộng Mục 3.4.5, ngưỡng này được xác định trên tập hiệu chỉnh 50 truy vấn tách biệt hoàn toàn với tập đánh giá)."
    )
    b3.add_p(
        "Trong quá trình triển khai, FAISS IndexFlatL2 ở chuẩn float32 phát sinh sai số triệt tiêu số học khi khai triển ||x − q||² = ||x||² + ||q||² − 2xᵀq với vận tốc trung bình khoảng 58 mph: ban đầu Recall@10 của HNSW bị chặn quanh 0,97 ở mốc 10K vector và ngay cả IndexFlatL2 chỉ đạt 0,995 trên PEMS-BAY 1,41M vector. Để xử lý triệt để, nhóm tính chuẩn đối chứng bằng vét cạn NumPy float64, trừ vector trung bình μ trước khi lập chỉ mục FAISS và tinh lọc lại 4k ứng viên từ Exact KNN bằng float64."
    )

    b3.add_heading("Kết quả so sánh sơ bộ từ 10.000 đến 1.410.754 vector", level=3)
    b3.add_p(
        "Bảng 3.9 và Hình 3.6 trình bày kết quả đại diện rút từ 90 dòng đo sơ bộ (trong tổng số 810 dòng thực nghiệm thuộc 36 lượt chạy) với Spark BRP-LSH (bucketLength = 4, numHashTables = 8) và FAISS HNSW (M = 32, efConstruction = 40, efSearch = 64)."
    )
    b3.add_table(
        "Bảng 3.9: Kết quả sơ bộ so sánh Exact KNN, Spark BRP-LSH và FAISS HNSW (bước trượt 12)",
        ["Tập dữ liệu", "N vector", "Phương pháp", "Recall@10", "Ứng viên", "Trễ TB / p95 (ms)", "Dựng (s)", "Chỉ mục (MiB)"],
        [
            ["METR-LA", "10.000", "Exact KNN (Flat fp32 + lọc fp64)", "1,000", "100%", "0,117 / 0,130", "0,000", "0,46"],
            ["METR-LA", "10.000", "Spark LSH (truy vấn đơn)", "0,953", "82,2%", "110,4 / 137,5", "0,25", "7,25"],
            ["METR-LA", "10.000", "Spark LSH (nối theo lô)", "0,956", "82,2%", "19,7 / -", "0,25", "7,25"],
            ["METR-LA", "10.000", "FAISS HNSW", "1,000", "7,19%", "0,059 / 0,071", "0,13", "3,05"],
            ["METR-LA", "100.000", "Exact KNN (Flat fp32 + lọc fp64)", "1,000", "100%", "0,381 / 0,375", "0,002", "4,58"],
            ["METR-LA", "100.000", "Spark LSH (truy vấn đơn)", "0,977", "82,0%", "282,5 / 307,8", "0,58", "72,5"],
            ["METR-LA", "100.000", "Spark LSH (nối theo lô)", "0,957", "82,0%", "186,8 / -", "0,58", "72,5"],
            ["METR-LA", "100.000", "FAISS HNSW", "1,000", "1,13%", "0,082 / 0,098", "1,22", "30,5"],
            ["METR-LA", "523.699", "Exact KNN (Flat fp32 + lọc fp64)", "1,000", "100%", "1,523 / 1,688", "0,008", "24,0"],
            ["METR-LA", "523.699", "Spark LSH (truy vấn đơn)", "0,987", "82,0%", "281,4 / 421,7", "6,83", "379,6"],
            ["METR-LA", "523.699", "Spark LSH (nối theo lô)", "0,955", "82,0%", "987,5 / -", "6,83", "379,6"],
            ["METR-LA", "523.699", "FAISS HNSW", "0,998", "0,27%", "0,126 / 0,153", "8,08", "159,9"],
            ["PEMS-BAY", "10.000", "Exact KNN (Flat fp32 + lọc fp64)", "1,000", "100%", "0,425 / 0,120", "0,002", "0,46"],
            ["PEMS-BAY", "10.000", "Spark LSH (truy vấn đơn)", "1,000", "89,8%", "82,2 / 105,4", "0,15", "7,25"],
            ["PEMS-BAY", "10.000", "FAISS HNSW", "1,000", "5,70%", "0,055 / 0,068", "0,12", "3,05"],
            ["PEMS-BAY", "1.410.754", "Exact KNN (Flat fp32 + lọc fp64)", "1,000", "100%", "5,186 / 5,418", "0,089", "64,6"],
            ["PEMS-BAY", "1.410.754", "Spark LSH (truy vấn đơn)", "1,000", "90,0%", "488,2 / 534,7", "2,02", "1.022,6"],
            ["PEMS-BAY", "1.410.754", "Spark LSH (nối theo lô)", "Tràn bộ nhớ / bỏ qua", "90,0%", "Tràn RAM (> 4 GB)", "2,02", "1.022,6"],
            ["PEMS-BAY", "1.410.754", "FAISS HNSW", "0,981", "0,10%", "0,148 / 0,186", "28,63", "430,7"],
        ],
        [0.72, 0.65, 1.25, 0.72, 0.60, 0.98, 0.58, 0.80],
        font_pt=8.0,
    )
    b3.add_figure(FIG_3_6, "Hình 3.6: Đường cong đánh đổi Recall@10 – Độ trễ (a) và tỷ lệ ứng viên, bộ nhớ chỉ mục (b) trên PEMS-BAY 1,41M vector", width_in=6.2)

    b3.add_heading("Phân tích độ nhạy siêu tham số HNSW và giới hạn của Spark BRP-LSH", level=3)
    b3.add_p(
        "Số liệu ở Bảng 3.9 khớp với phân tích lý thuyết về Spark BRP-LSH tại Mục 2.4.2. Vì chỉ dùng khuếch đại OR (K = 1) trên không gian 12 chiều, tỷ lệ ứng viên hầu như giữ nguyên khi quy mô tăng 141 lần: ở r = 2 là 65% (METR-LA) và 81,5% (PEMS-BAY); ở r = 4 là 82% và 90%; ở r = 8 là 93,3% và 97,3%. Trong lượt sơ bộ này (L = 8), để giữ Recall@10 ≥ 0,95, Spark LSH buộc phải tính khoảng cách trên ít nhất 81% tập chỉ mục. Chi phí lập lịch Spark job đẩy độ trễ truy vấn đơn lên 281–488 ms, trong khi phép nối theo lô phát sinh khoảng 200 × 1,15M cặp ứng viên gây tràn heap JVM trên driver 4 GB tại 1,41M vector; dung lượng bảng băm cũng đạt 1.022,6 MiB (gấp 2,4× HNSW và 15,8× Exact Flat)."
    )
    b3.add_p(
        "Với FAISS HNSW (Bảng 3.10), trên METR-LA 524K cấu hình M = 16 vẫn đạt Recall@10 = 0,993 khi nâng efSearch lên 128. Tuy nhiên, trên tập dày đặc hơn như PEMS-BAY 1,41M vector, mức M = 16 dừng ở Recall@10 = 0,948 dù tăng efSearch = 128 (0,148 ms). Nâng bậc kết nối lên M = 32 khắc phục giới hạn này: đạt Recall@10 = 0,981 tại efSearch = 64 (0,148 ms, khoảng 6.760 truy vấn/giây, nhanh hơn Exact KNN 35× khi chỉ xét 0,10% dữ liệu) và đạt 0,992 tại efSearch = 128 (0,252 ms). Dung lượng đo được của HNSW M = 32 là 430,7 MiB, khớp sát ước tính lý thuyết N · (4d + 8M) = 304 byte/vector ở tầng 0 (409 MiB) cộng khoảng 5,3% cho các tầng trên."
    )
    b3.add_table(
        "Bảng 3.10: Phân tích độ nhạy siêu tham số FAISS HNSW (M, efSearch) trên METR-LA (524K) và PEMS-BAY (1,41M)",
        ["Tập dữ liệu (N)", "Cấu hình HNSW", "efSearch = 16", "efSearch = 32", "efSearch = 64", "efSearch = 128", "Dựng / Chỉ mục"],
        [
            ["METR-LA (523.699)", "M=16, efConst=40", "0,889 (0,048 ms)", "0,952 (0,058 ms)", "0,984 (0,086 ms)", "0,993 (0,154 ms)", "6,00 s / 96,0 MiB"],
            ["METR-LA (523.699)", "M=32, efConst=40", "0,973 (0,060 ms)", "0,993 (0,079 ms)", "0,998 (0,126 ms)", "0,999 (0,215 ms)", "8,08 s / 159,9 MiB"],
            ["PEMS-BAY (1.410.754)", "M=16, efConst=40", "0,814 (0,053 ms)", "0,891 (0,059 ms)", "0,937 (0,089 ms)", "0,948 (0,148 ms)", "16,58 s / 258,7 MiB"],
            ["PEMS-BAY (1.410.754)", "M=32, efConst=40", "0,954 (0,079 ms)", "0,975 (0,103 ms)", "0,981 (0,148 ms)", "0,992 (0,252 ms)", "28,63 s / 430,7 MiB"],
        ],
        [1.15, 0.90, 0.85, 0.85, 0.85, 0.88, 0.82],
        font_pt=8.0,
    )

    b3.add_heading("Thực nghiệm chính thức ở quy mô từ 6,28M đến 16,92M vector (bước trượt 1)", level=3)
    b3.add_p(
        "Đợt đo chính thức chạy trên máy ảo Ubuntu 24.04 x86_64 (6 vCPU, 15 GiB RAM khả dụng) với cấu hình Spark tinh chỉnh (48 phân hoạch shuffle, AQE, Kryo, driver 2 GB) ở bước trượt 1, tạo 6.275.355 cửa sổ hợp lệ (6.275.155 vector chỉ mục) trên METR-LA và 16.924.298 cửa sổ (16.924.098 vector chỉ mục) trên PEMS-BAY. Mỗi cấu hình chạy trên 200 truy vấn ngẫu nhiên, k = 10 và lấy trung vị 3 lần lặp độc lập (riêng Exact KNN toàn tập tổng hợp trung vị 9 lần lặp qua 3 mức efConstruction). Do Spark LSH không giảm tỷ lệ ứng viên theo N, nhánh tinh chỉnh Spark BRP-LSH được khảo sát riêng ở bước trượt 12. Kết quả được tổng hợp tại Bảng 3.11 và Hình 3.7."
    )
    b3.add_table(
        "Bảng 3.11: Kết quả chính thức Exact KNN và FAISS HNSW (M = 32, efConstruction = 40, efSearch = 64, bước trượt 1)",
        ["Tập dữ liệu", "N vector", "Phương pháp", "Recall@10", "Ứng viên", "Trễ TB / p95 (ms)", "Dựng (s)", "Chỉ mục (MiB)"],
        [
            ["METR-LA", "1.000.000", "Exact KNN (Flat fp32 + lọc fp64)", "1,0000", "100%", "3,389 / 3,739", "0,06", "45,8"],
            ["METR-LA", "1.000.000", "FAISS HNSW (efSearch=64)", "0,9990", "0,15%", "0,142 / 0,169", "20,0", "305,3"],
            ["METR-LA", "6.275.155", "Exact KNN (Flat fp32 + lọc fp64)", "1,0000", "100%", "23,002 / 24,906", "0,39", "287,3"],
            ["METR-LA", "6.275.155", "FAISS HNSW (efSearch=64)", "0,9965", "0,028%", "0,204 / 0,235", "183,7", "1.915,9"],
            ["PEMS-BAY", "1.000.000", "Exact KNN (Flat fp32 + lọc fp64)", "1,0000", "100%", "3,427 / 3,722", "0,06", "45,8"],
            ["PEMS-BAY", "1.000.000", "FAISS HNSW (efSearch=64)", "0,9975", "0,14%", "0,137 / 0,170", "19,4", "305,3"],
            ["PEMS-BAY", "5.000.000", "Exact KNN (Flat fp32 + lọc fp64)", "1,0000", "100%", "18,325 / 20,268", "0,31", "228,9"],
            ["PEMS-BAY", "5.000.000", "FAISS HNSW (efSearch=64)", "0,9985", "0,031%", "0,181 / 0,220", "135,0", "1.526,6"],
            ["PEMS-BAY", "16.924.098", "Exact KNN (Flat fp32 + lọc fp64)", "1,0000", "100%", "81,670 / 83,330", "1,06", "774,7"],
            ["PEMS-BAY", "16.924.098", "FAISS HNSW (efSearch=64)", "0,9740", "0,0097%", "0,516 / 0,628", "770,1", "5.166,9"],
        ],
        [0.72, 0.72, 1.25, 0.65, 0.60, 0.96, 0.58, 0.82],
        font_pt=8.0,
    )
    b3.add_figure(FIG_3_7, "Hình 3.7: Đường cong đánh đổi Recall@10 – Độ trễ theo efConstruction ∈ {40, 100, 200} trên METR-LA (6,28M) và PEMS-BAY (16,92M)", width_in=6.2)
    b3.add_p(
        "Khi quy mô PEMS-BAY tăng 16,9× (từ 1M lên 16,92M vector), độ trễ Exact KNN tăng 23,8× (từ 3,43 lên 81,67 ms), trong khi HNSW (efSearch = 64) chỉ tăng 3,8× (từ 0,137 lên 0,516 ms), nhanh hơn Exact KNN 113× trên METR-LA (duyệt 0,028% ứng viên) và 158× trên PEMS-BAY (0,0097% ứng viên). Đỉnh RSS của cả Python và JVM driver 2 GB đạt 5.674 MiB trên METR-LA và 10.481 MiB trên PEMS-BAY (chỉ mục chiếm 5.166,9 MiB, tương đương 320 byte/vector), nằm gọn trong 15 GiB RAM khả dụng. Nếu nâng efSearch lên 128 tại efConstruction = 40, HNSW trên 16,92M vector đạt Recall@10 = 0,9920 ở 0,914 ms (nhanh hơn Exact KNN 89×). Khảo sát efConstruction ∈ {40, 100, 200} (Bảng 3.12) cho thấy mức 200 giúp METR-LA 6,28M đạt Recall@10 = 0,9995 ở 0,173 ms, còn trên PEMS-BAY 16,92M ba đường cong gần trùng nhau nên efConstruction = 40 hiệu quả hơn nhờ thời gian dựng chỉ mục ngắn hơn đáng kể (770 s so với 2.514 s)."
    )
    b3.add_p(
        "Với nhánh tinh chỉnh Spark BRP-LSH ở bước trượt 12 (quét r ∈ {0,25; 0,5; 1}, L ∈ {16, 32}, driver 8 GB, lặp 3 lần, Bảng 3.12), bốn cấu hình lọc được dưới 50% ứng viên (26,5–44,1%) chỉ đạt Recall@10 từ 0,683 đến 0,887. Để vượt ngưỡng Recall@10 = 0,90 cần giữ ít nhất 57% ứng viên, kéo bộ nhớ bảng băm lên 3.347,7 MiB trên PEMS-BAY 1,41M với L = 32 (gấp 7,8× HNSW M = 32). Phép nối theo lô trên PEMS-BAY 1,41M tràn đĩa shuffle (27 GB) và hết heap 8 GB ở L = 32 nên không tiếp tục đo ở các lần lặp chính thức."
    )
    b3.add_table(
        "Bảng 3.12: Khảo sát efConstruction (bước trượt 1) và tinh chỉnh Spark BRP-LSH (bước trượt 12) tại quy mô toàn tập",
        ["Tập dữ liệu (N)", "Phương pháp và tham số", "Recall@10 (đơn / nối)", "Ứng viên", "Trễ TB (ms)", "Dựng / Chỉ mục"],
        [
            ["METR-LA (6,28M)", "HNSW M=32, efConst=40, efSearch=64", "0,9965", "0,028%", "0,204", "183,7 s / 1.915,9 MiB"],
            ["METR-LA (6,28M)", "HNSW M=32, efConst=100, efSearch=64", "0,9965", "0,021%", "0,158", "283,9 s / 1.915,9 MiB"],
            ["METR-LA (6,28M)", "HNSW M=32, efConst=200, efSearch=64", "0,9995", "0,024%", "0,173", "533,6 s / 1.915,9 MiB"],
            ["PEMS-BAY (16,92M)", "HNSW M=32, efConst=40, efSearch=64", "0,9740", "0,0097%", "0,516", "770,1 s / 5.166,9 MiB"],
            ["PEMS-BAY (16,92M)", "HNSW M=32, efConst=100, efSearch=64", "0,9620", "0,0073%", "0,366", "1.253,2 s / 5.166,9 MiB"],
            ["PEMS-BAY (16,92M)", "HNSW M=32, efConst=200, efSearch=64", "0,9685", "0,0081%", "0,406", "2.513,7 s / 5.166,9 MiB"],
            ["METR-LA (524K, bước 12)", "Spark LSH r=0,25, L=16", "0,683 / 0,700", "26,5%", "341 / 424", "667,3 MiB"],
            ["METR-LA (524K, bước 12)", "Spark LSH r=0,5, L=16", "0,843 / 0,848", "43,7%", "316 / 673", "667,3 MiB"],
            ["METR-LA (524K, bước 12)", "Spark LSH r=1,0, L=32", "0,987 / 0,957", "75,6%", "565 / 2.272", "1.242,7 MiB"],
            ["PEMS-BAY (1,41M, bước 12)", "Spark LSH r=0,25, L=16", "0,887 / bỏ qua", "44,1%", "773 / -", "1.797,6 MiB"],
            ["PEMS-BAY (1,41M, bước 12)", "Spark LSH r=0,5, L=16", "0,973 / bỏ qua", "63,6%", "773 / -", "1.797,6 MiB"],
            ["PEMS-BAY (1,41M, bước 12)", "Spark LSH r=1,0, L=32", "1,000 / bỏ qua", "87,2%", "1.452 / -", "3.347,7 MiB"],
        ],
        [1.15, 1.40, 0.90, 0.68, 0.85, 1.32],
        font_pt=8.0,
    )
    b3.add_p(
        "Để đánh giá ảnh hưởng của tiền xử lý GIGO lên kết quả tìm kiếm, nhóm thực hiện hai phép so sánh. Ở thử nghiệm ghép cặp 10.000 chỉ mục và 50 truy vấn cùng khóa thời gian trên METR-LA (bước trượt 12), nếu loại cửa sổ chứa 0.0 từ đầu thì tập top-10 trùng 100%, còn nếu giữ nguyên 0.0 ở bản thô thì có 247/10.050 vector đổi giá trị và 10/50 truy vấn đổi danh sách top-10 (trùng trung bình 97,8%). Ở quy mô toàn tập với bước trượt 1 (efConstruction = 40, M = 32, trung vị 3 lần lặp, Bảng 3.13), làm sạch GIGO giúp khôi phục thêm cửa sổ hợp lệ nhưng giữ ổn định xu hướng đánh đổi giữa độ chính xác và độ trễ của FAISS HNSW."
    )
    b3.add_table(
        "Bảng 3.13: So sánh trung vị 3 lần lặp (bước trượt 1, efConstruction = 40, toàn tập) giữa dữ liệu thô và sạch GIGO",
        ["Tập dữ liệu", "Cửa sổ hợp lệ (thô sang sạch)", "Phương pháp", "Recall@10 (thô sang sạch)", "Trễ TB, ms (thô sang sạch)"],
        [
            ["METR-LA", "6.275.355 → 6.426.241 (+150.886)", "Exact KNN (Flat fp32 + lọc fp64)", "1,000 → 1,000", "23,011 → 24,192"],
            ["METR-LA", "6.275.355 → 6.426.241", "HNSW efSearch=16", "0,963 → 0,968", "0,089 → 0,090"],
            ["METR-LA", "6.275.355 → 6.426.241", "HNSW efSearch=32", "0,993 → 0,991", "0,115 → 0,130"],
            ["METR-LA", "6.275.355 → 6.426.241", "HNSW efSearch=64", "0,997 → 0,998", "0,204 → 0,213"],
            ["METR-LA", "6.275.355 → 6.426.241", "HNSW efSearch=128", "1,000 → 1,000", "0,350 → 0,368"],
            ["PEMS-BAY", "16.924.298 → 16.929.304 (+5.006)", "Exact KNN (Flat fp32 + lọc fp64)", "1,000 → 1,000", "81,698 → 84,452"],
            ["PEMS-BAY", "16.924.298 → 16.929.304", "HNSW efSearch=16", "0,929 → 0,942", "0,207 → 0,178"],
            ["PEMS-BAY", "16.924.298 → 16.929.304", "HNSW efSearch=32", "0,962 → 0,974", "0,286 → 0,277"],
            ["PEMS-BAY", "16.924.298 → 16.929.304", "HNSW efSearch=64", "0,974 → 0,990", "0,516 → 0,490"],
            ["PEMS-BAY", "16.924.298 → 16.929.304", "HNSW efSearch=128", "0,992 → 0,991", "0,914 → 0,873"],
        ],
        [0.85, 1.75, 1.25, 1.20, 1.25],
        font_pt=8.0,
    )
    b3.add_p(
        "Bảng 3.13 lấy trung vị 3 lượt đo cùng cấu hình efConstruction = 40 cho HNSW trên dữ liệu thô và sạch. Bảng 3.11 gộp 9 lượt Exact KNN khi mô tả độ trễ chung. Các hệ số tăng tốc 113× và 158× dùng 3 lượt Exact KNN cùng nhóm chạy với HNSW. Sau GIGO, thời gian dựng chỉ mục toàn tập tăng từ 183,7 lên 200,9 s trên METR-LA và từ 770,1 lên 791,6 s trên PEMS-BAY. Đỉnh RSS trung vị của hai bản sạch là 5.722 và 10.412 MiB."
    )
    b3.add_p(
        "Số cửa sổ hợp lệ tăng lên sau làm sạch GIGO nhờ nội suy các khoảng thiếu ngắn: trên METR-LA, khôi phục 24.254 ô 0.0 ngắn giúp tăng ròng 816.672 − 665.786 = +150.886 cửa sổ; trên PEMS-BAY, nội suy toàn bộ 521 ô 0.0 tách rời (+6.252 cửa sổ) trừ đi 1.246 cửa sổ mất do loại cụm 521 điểm vượt 80 mph cho mức tăng ròng +5.006 cửa sổ. Ở bước trượt 1 với chia ngẫu nhiên, các cửa sổ liền kề cùng cảm biến chồng lấn 11/12 bước nên thử nghiệm 6,28M–16,92M vector phản ánh bài toán chịu tải chỉ mục ANN ở mật độ cao; việc chia tách theo thời gian được khảo sát tiếp ở Mục 3.4.5."
    )

    b3.add_heading("Thí nghiệm mở rộng: FAISS IVF-Flat, IVF-PQ và đặc trưng đồ thị 24 chiều (bước trượt 12)", level=3)
    b3.add_p(
        "Để đánh giá thêm nhóm chỉ mục phân vùng Voronoi tiết kiệm RAM (IVF-Flat, IVF-PQ) và kiểm tra đặc trưng không - thời gian tích hợp lân cận đồ thị 24 chiều, nhóm thực hiện 3 lượt thí nghiệm mở rộng trên dữ liệu sạch GIGO ở bước trượt 12 (máy Windows x86_64, 16 CPU logic, 15,69 GiB RAM). Tập dữ liệu được chia theo thời gian: tách 200 truy vấn đánh giá và 50 truy vấn hiệu chỉnh ngưỡng độc lập ở đoạn cuối chuỗi có vùng đệm cách tập chỉ mục (còn 473.368 vector trên 537.217 cửa sổ METR-LA và 1.241.754 vector trên 1.411.398 cửa sổ PEMS-BAY). Recall@10 của IVF-PQ được tính trên khoảng cách Euclid thực float64 giữa truy vấn và vector gốc; đặc trưng 24 chiều được tạo bằng cách ghép thêm 12 chiều vận tốc trung bình có trọng số của các cảm biến lân cận theo ma trận kề riêng của từng bộ cảm biến (adj_mx.pkl cho METR-LA và adj_mx_bay.pkl cho PEMS-BAY). Đồ thị Hàng Xanh minh họa GIS độc lập."
    )
    b3.add_table(
        "Bảng 3.14: So sánh mở rộng 6 phương pháp trên dữ liệu sạch 12 chiều (bước trượt 12, chia theo thời gian)",
        ["Tập dữ liệu (N chỉ mục)", "Phương pháp và cấu hình", "Recall@10", "Ứng viên", "Trễ TB / p95 (ms)", "Dựng (s)", "Chỉ mục (MiB)"],
        [
            ["METR-LA sạch (473.368)", "Exact KNN (Flat fp32 + lọc fp64)", "1,0000", "100%", "4,043 / 4,769", "0,01", "21,67"],
            ["METR-LA sạch (473.368)", "Spark LSH đơn (r=4, L=8)", "1,0000", "82,09%", "240,55 / 271,24", "0,92", "343,13"],
            ["METR-LA sạch (473.368)", "Spark LSH nối (r=4, L=8, hiệu chỉnh)", "0,9230", "80,45%", "758,34 / -", "0,92", "343,13"],
            ["METR-LA sạch (473.368)", "FAISS HNSW (M=32, efSearch=64)", "0,9985", "0,291%", "0,155 / 0,194", "8,97", "144,51"],
            ["METR-LA sạch (473.368)", "FAISS IVF-Flat (nlist=688, nprobe=16)", "0,9935", "3,142%", "0,121 / 0,155", "4,04", "25,32"],
            ["METR-LA sạch (473.368)", "FAISS IVF-PQ (nlist=688, M=4, nprobe=16)", "0,6135", "3,142%", "0,138 / 0,173", "4,92", "5,47"],
            ["PEMS-BAY sạch (1.241.754)", "Exact KNN (Flat fp32 + lọc fp64)", "1,0000", "100%", "7,263 / 8,585", "0,02", "56,84"],
            ["PEMS-BAY sạch (1.241.754)", "Spark LSH đơn (r=4, L=8)", "1,0000", "87,30%", "525,60 / 567,95", "2,02", "900,10"],
            ["PEMS-BAY sạch (1.241.754)", "Spark LSH nối (N > 600K)", "bỏ qua", "89,46%", "-", "2,02", "900,10"],
            ["PEMS-BAY sạch (1.241.754)", "FAISS HNSW (M=32, efSearch=64)", "0,9855", "0,113%", "0,116 / 0,148", "25,91", "379,13"],
            ["PEMS-BAY sạch (1.241.754)", "FAISS IVF-Flat (nlist=1114, nprobe=16)", "0,9970", "2,407%", "0,268 / 0,424", "9,23", "66,38"],
            ["PEMS-BAY sạch (1.241.754)", "FAISS IVF-PQ (nlist=1114, M=4, nprobe=16)", "0,5950", "2,407%", "0,292 / 0,444", "15,67", "14,28"],
        ],
        [1.15, 1.50, 0.65, 0.62, 0.96, 0.58, 0.84],
        font_pt=7.8,
    )
    b3.add_table(
        "Bảng 3.15: So sánh vector không - thời gian tích hợp đồ thị 24 chiều (bước trượt 12, chia theo thời gian)",
        ["Tập dữ liệu 24 chiều (N)", "Phương pháp và cấu hình", "Recall@10", "Ứng viên", "Trễ TB / p95 (ms)", "Dựng (s)", "Chỉ mục (MiB)"],
        [
            ["METR-LA 24D (473.368)", "Exact KNN (Flat fp32 + lọc fp64)", "1,0000", "100%", "3,061 / 3,648", "0,01", "43,34"],
            ["METR-LA 24D (473.368)", "Spark LSH nối (r=4, L=8, hiệu chỉnh)", "0,8820", "84,22%", "1.357,19 / -", "0,88", "386,48"],
            ["METR-LA 24D (473.368)", "FAISS HNSW (M=32, efSearch=64)", "0,9925", "0,314%", "0,110 / 0,136", "7,93", "166,18"],
            ["METR-LA 24D (473.368)", "FAISS IVF-Flat (nlist=688, nprobe=16)", "0,9925", "3,094%", "0,152 / 0,199", "3,39", "47,02"],
            ["METR-LA 24D (473.368)", "FAISS IVF-PQ (nlist=688, M=4, nprobe=16)", "0,3815", "3,094%", "0,113 / 0,144", "4,85", "5,51"],
            ["PEMS-BAY 24D (1.241.754)", "Exact KNN (Flat fp32 + lọc fp64)", "1,0000", "100%", "8,888 / 10,368", "0,03", "113,69"],
            ["PEMS-BAY 24D (1.241.754)", "Spark LSH đơn (r=4, L=8)", "1,0000", "93,24%", "543,52 / 603,94", "1,97", "1.013,80"],
            ["PEMS-BAY 24D (1.241.754)", "FAISS HNSW (M=32, efSearch=64)", "0,9950", "0,116%", "0,130 / 0,173", "26,55", "435,98"],
            ["PEMS-BAY 24D (1.241.754)", "FAISS IVF-Flat (nlist=1114, nprobe=16)", "0,9970", "2,093%", "0,273 / 0,358", "8,94", "123,27"],
            ["PEMS-BAY 24D (1.241.754)", "FAISS IVF-PQ (nlist=1114, M=4, nprobe=16)", "0,3750", "2,093%", "0,215 / 0,279", "11,41", "14,35"],
        ],
        [1.15, 1.50, 0.65, 0.62, 0.96, 0.58, 0.84],
        font_pt=7.8,
    )
    b3.add_p(
        "Trên PEMS-BAY 12 chiều (1,24M vector), IVF-Flat (nprobe = 16) đạt Recall@10 = 0,9970 ở 0,268 ms (nhanh hơn Exact KNN 27×). Chỉ mục 66,38 MiB nhỏ hơn chỉ mục HNSW 5,7 lần và dựng nhanh hơn 2,8 lần. IVF-PQ (4 đoạn, 8 bit) nén chỉ mục 12 chiều còn 5,47 MiB trên METR-LA và 14,28 MiB trên PEMS-BAY. Ở nprobe = 16, Recall@10 tính theo khoảng cách Euclid float64 trên PEMS-BAY đạt 0,5950 ở 12 chiều và 0,3750 ở 24 chiều. Cần đo lại Recall, độ trễ và bộ nhớ nếu tăng số đoạn hoặc thêm tầng tinh lọc."
    )
    b3.add_p(
        "Khi mở rộng lên 24 chiều, dung lượng Exact KNN tăng gấp đôi (từ 56,84 lên 113,69 MiB trên PEMS-BAY), còn HNSW M = 32 có kích thước chỉ mục tăng khoảng 15% (379,13 lên 435,98 MiB) và vẫn đạt Recall@10 = 0,9950 ở 0,130 ms (nhanh hơn Exact KNN 68,5×). Với Spark LSH nối theo lô trên METR-LA 473K, ngưỡng được hiệu chỉnh trên 50 truy vấn riêng. Recall@10 đạt 0,9230 ở 12 chiều và 0,8820 ở 24 chiều. Lượt sơ bộ dùng quy mô và cách chia khác, nên các số này chỉ mô tả kết quả của từng thiết lập."
    )

    # --- 3.5 ---
    b3.add_heading("Kịch bản 4: Nghiên cứu tình huống TP.HCM (Hàng Xanh, thời tiết) và Web Dashboard", level=2)

    b3.add_heading("Kiểm tra cấu trúc GIS và đối chiếu OpenStreetMap đồ thị Hàng Xanh", level=3)
    b3.add_p(
        "Đồ thị đường bộ quanh tâm Ngã tư Hàng Xanh (10.8012, 106.7114) cùng bản đồ 207 cảm biến METR-LA được kiểm tra hình học và đối chiếu trực tiếp trên nền OpenStreetMap (Bảng 3.16). Kết quả xác nhận toàn bộ nút, cạnh và tọa độ hợp lệ, chỉ có nút biên HX_20 nằm ngoài bán kính trích xuất 1.000 m."
    )
    b3.add_table(
        "Bảng 3.16: Kết quả kiểm tra cấu trúc GIS đồ thị Hàng Xanh và cảm biến METR-LA",
        ["Đối tượng kiểm tra", "Nhóm tiêu chí kiểm định", "Trạng thái", "Kết quả đo thực tế"],
        [
            ["Đồ thị Hàng Xanh", "Số lượng nút (15–25) và tính duy nhất mã", "Đạt", "20 nút (HX_01–HX_20), không trùng mã nút"],
            ["Đồ thị Hàng Xanh", "Khớp tọa độ UTM 48N với Haversine (≤ 25 m)", "Đạt", "Đầy đủ tọa độ UTM; sai lệch khoảng cách tâm tối đa 4,9 m"],
            ["Đồ thị Hàng Xanh", "Nằm trong bán kính trích xuất 1.000 m", "Cảnh báo", "Nút biên HX_20 ở 1.117,4 m (1.122 m Haversine) trên trục XVNT"],
            ["Đồ thị Hàng Xanh", "Toàn vẹn cạnh (đầu mút, không vòng lặp/trùng)", "Đạt", "37 cung hợp lệ, 0 vòng lặp tự thân, 0 cạnh trùng, tỷ lệ độ dài/chim bay ≥ 0,932"],
            ["Đồ thị Hàng Xanh", "Bậc vào/ra, nút cô lập, cờ một chiều/hai chiều", "Đạt", "0 nút cô lập; HX_14 chỉ ra (0/1), HX_20 chỉ vào (1/0); 14 cặp hai chiều khớp thuộc tính"],
            ["Cảm biến METR-LA", "Đủ 207 cảm biến, duy nhất, thuộc vùng LA", "Đạt", "207/207 khớp bảng thống kê cảm biến; vĩ độ 34.0430–34.2216, kinh độ -118.5368–-118.1829"],
        ],
        [1.15, 2.05, 0.85, 2.25],
        font_pt=8.2,
    )
    b3.add_p(
        "Nút biên HX_20 được giữ lại vì cung E_35 (HX_17 → HX_20, dài 200,51 m) nối từ HX_17 trong vùng 1.000 m ra hướng Cầu Thị Nghè, giúp bảo toàn liên thông hành lang Xô Viết Nghệ Tĩnh phía Nam và giữ ổn định kích thước ma trận W (20 × 20). Cả 9 cung một chiều (Bảng 3.17) đều khớp với phân luồng giao thông thực tế khu vực Bình Thạnh trên OpenStreetMap, gồm trục Đinh Bộ Lĩnh một chiều vào Hàng Xanh, trục Xô Viết Nghệ Tĩnh một chiều đi Cầu Sơn – Ung Văn Khiêm và hai nhánh tách dải phân cách cứng trên đại lộ Điện Biên Phủ qua nút Nguyễn Gia Trí."
    )
    b3.add_table(
        "Bảng 3.17: Đối chiếu OpenStreetMap 9 cung đường một chiều trên đồ thị Hàng Xanh (20 nút, 37 cung)",
        ["Mã cạnh", "Chiều lưu thông", "Tuyến đường (OSM)", "Độ dài và cấp đường", "Diễn giải phân luồng"],
        [
            ["E_05", "HX_01 → HX_11", "Cầu Sơn / Xô Viết Nghệ Tĩnh", "577,99 m, primary (3 làn)", "Luồng một chiều trên XVNT từ Hàng Xanh đi Cầu Sơn"],
            ["E_27", "HX_11 → HX_18", "Xô Viết Nghệ Tĩnh", "314,10 m, primary (3 làn)", "Nối tiếp luồng một chiều hướng ngã năm Đài Liệt Sĩ / Ung Văn Khiêm"],
            ["E_31", "HX_14 → HX_04", "Đinh Bộ Lĩnh / Cầu Đinh Bộ Lĩnh", "594,79 m, primary (4 làn)", "Cửa ngõ một chiều từ Cầu Đinh Bộ Lĩnh vào Hàng Xanh (HX_14: in=0, out=1)"],
            ["E_13", "HX_04 → HX_03", "Đinh Bộ Lĩnh", "201,51 m, primary (4 làn)", "Tiếp nối dòng Đinh Bộ Lĩnh từ Bạch Đằng về giao lộ Điện Biên Phủ"],
            ["E_36", "HX_18 → HX_15", "Ung Văn Khiêm", "491,21 m, secondary (2 làn)", "Nhánh kết nối trục Ung Văn Khiêm rẽ sang Nguyễn Gia Trí (D2)"],
            ["E_08", "HX_02 → HX_08", "Điện Biên Phủ", "312,33 m, trunk (4 làn)", "Chiều ra Cầu Văn Thánh 1 dọc dải phân cách đại lộ Điện Biên Phủ"],
            ["E_19", "HX_07 → HX_02", "Điện Biên Phủ", "214,70 m, trunk (4 làn)", "Chiều ngược hướng Tây từ nút Nguyễn Gia Trí về chân Cầu vượt Hàng Xanh"],
            ["E_21", "HX_08 → HX_07", "Điện Biên Phủ", "81,64 m, trunk (4 làn)", "Đoạn nối quay đầu dọc dải phân cách cứng tại nút Nguyễn Gia Trí"],
            ["E_35", "HX_17 → HX_20", "Xô Viết Nghệ Tĩnh", "200,51 m, primary (2 làn)", "Nhánh một chiều hướng về Thị Nghè (giữ HX_20 để bảo toàn biên Nam)"],
        ],
        [0.58, 1.00, 1.45, 1.32, 1.95],
        font_pt=8.0,
    )

    b3.add_heading("Phân tích bối cảnh khí tượng Open-Meteo khu vực Hàng Xanh", level=3)
    b3.add_p(
        "Chuỗi khí tượng 90 ngày mùa mưa (16/08–13/11/2026, 2.160 giờ theo múi giờ Asia/Ho_Chi_Minh) lấy từ Open-Meteo [17] tại điểm lưới gần Hàng Xanh nhất (10.791, 106.711) cho thấy đặc trưng mưa chiều rõ rệt của khí hậu nhiệt đới (Bảng 3.18 và Hình 3.2b). Trong 90 ngày khảo sát có 88 ngày ghi nhận mưa với tổng lượng mưa 696,5 mm và 898/2.160 giờ có mưa (41,6%). Riêng 111 giờ mưa từ 2,0 mm/h trở lên tập trung dày nhất vào khung 13:00–17:00 (đỉnh lúc 16:00 với 18 giờ và 17:00 với 11 giờ), ghi nhận theo giờ địa phương. Chuỗi thời tiết chỉ mô tả thời điểm mưa vì chưa có vận tốc cùng kỳ tại Hàng Xanh."
    )
    b3.add_table(
        "Bảng 3.18: Thống kê mô tả 90 ngày dữ liệu khí tượng Open-Meteo khu vực Hàng Xanh (N = 2.160 giờ)",
        ["Biến khí tượng", "Trung bình", "Độ lệch chuẩn", "Min / Trung vị / Max", "Đặc trưng mùa mưa"],
        [
            ["Lượng mưa (mm/h)", "0,322", "0,865", "0,0 / 0,0 / 10,4 mm/h", "898 giờ mưa (41,6%); 88/90 ngày mưa; đỉnh ngày 41,6 mm (22/09/2026)"],
            ["Nhiệt độ ở độ cao 2 m (°C)", "27,81", "2,27", "24,2 / 27,1 / 34,7 °C", "Biên độ ngày - đêm dịu hơn vào các ngày mưa chiều kéo dài"],
            ["Độ ẩm tương đối (%)", "82,51", "12,66", "42,0 / 86,0 / 100,0 %", "75% số giờ có độ ẩm ≥ 74%"],
            ["Tốc độ gió ở độ cao 10 m (km/h)", "7,37", "4,00", "0,0 / 6,7 / 22,3 km/h", "Gió nhẹ đến trung bình, cực đại 22,3 km/h khi có giông"],
        ],
        [1.75, 0.72, 0.78, 1.35, 1.70],
        font_pt=8.2,
    )

    b3.add_heading("Triển khai Web Dashboard tương tác (Streamlit và Folium)", level=3)
    b3.add_p(
        "Ứng dụng Web Dashboard xây dựng bằng Streamlit nạp trực tiếp các bảng kết quả thực nghiệm và bố trí thành bốn trang chức năng: Tổng quan pipeline, Bản đồ GIS Hàng Xanh / METR-LA và thời tiết, Benchmark Explorer, và LSH/ANN Explorer (trên trang LSH/ANN, Exact KNN bản thô hiển thị trung vị gộp 9 lần đo qua ba mức efConstruction). Hình 3.8 đến Hình 3.16 minh họa giao diện hoạt động thực tế của ứng dụng trên nền bản đồ OpenStreetMap [18]."
    )
    for filename, caption, analysis in DASHBOARD_FIGURES:
        image_path = BASE_DIR / "04_hcm_dashboard" / "nghiem_thu_anh" / filename
        if not image_path.is_file():
            raise FileNotFoundError(f"Thiếu ảnh nghiệm thu Dashboard: {image_path}")
        b3.add_figure(image_path, caption, width_in=4.2)
        b3.add_p(analysis, space_before=2, space_after=6)

    # --- 3.6 ---
    b3.add_heading("Đánh giá ưu nhược điểm và khả năng mở rộng của hệ thống", level=2)
    b3.add_p(
        "Về ưu điểm, hệ thống có tính tái lập cao nhờ chuẩn hóa lược đồ Parquet 6 cột (TIMESTAMP_NTZ), đo độc lập tài nguyên cho cả tiến trình Python và JVM, khắc phục sai số dấu phẩy động float32 bằng tinh lọc float64 và tránh tràn heap JVM bằng cơ chế xuất dữ liệu qua Parquet trung gian."
    )
    b3.add_p(
        "Về hạn chế, các thử nghiệm Spark hiện mới vận hành ở chế độ cục bộ đa lõi trên một máy, Spark BRP-LSH còn tỷ lệ ứng viên cao (82–90%) trên không gian 12 chiều và dữ liệu khu vực Hàng Xanh chưa có chuỗi vận tốc cảm biến cùng thời điểm với chuỗi mưa Open-Meteo."
    )
    b3.add_p(
        "Hướng mở rộng là triển khai pipeline trên cụm Spark nhiều máy và đo lại thời gian, RAM và chi phí truyền dữ liệu. Có thể dùng đồ thị Hàng Xanh và ma trận Gaussian W để bổ sung lớp vận tốc khi có dữ liệu cùng địa bàn và cùng kỳ."
    )

    b3.add_p("Nguồn đối chiếu trong 03 Sản phẩm/1. Bộ data + code/code: spark_tuning_results.csv cho Bảng 3.2 (lượt 4f0bc93b), evidence_gate_a/summary.json cho Bảng 3.7, benchmark_results.csv cho Bảng 3.8 (lượt 2befd6f5) và knn_lsh_faiss_results.csv cho Bảng 3.11, 3.14, 3.15. README trong gói chỉ rõ đường dẫn và lệnh chạy kiểm chứng.")

    # ==========================================================================
    # G. KẾT LUẬN & HƯỚNG PHÁT TRIỂN
    # ==========================================================================
    b_concl = SectionBuilder(doc, anchor_concl)
    b_concl.add_p("1. Kết luận tổng hợp", bold=True, space_before=6)
    b_concl.add_p(
        "Đề tài đã hoàn thành việc xây dựng và đánh giá pipeline xử lý dữ liệu lớn giao thông trên đồ thị không - thời gian bằng Apache Spark, lưu trữ cột Parquet, quy trình tiền xử lý GIGO và các phương pháp tìm kiếm láng giềng gần đúng, đáp ứng đầy đủ năm mục tiêu đề ra."
    )
    b_concl.add_p(
        "Ở tầng lưu trữ và tiền xử lý, lược đồ Parquet 6 cột nén Snappy phân vùng theo tháng giúp giảm 7,1× dung lượng METR-LA (còn 9,8 MiB) và 3,2× PEMS-BAY (còn 25,4 MiB), còn cấu hình Spark tinh chỉnh (48 phân hoạch, AQE, Kryo) giảm 31–40% RAM ở các tác vụ nặng và xuất ổn định 16,92 triệu vector cửa sổ trượt qua Parquet trung gian. Quy trình GIGO kiểm tra 24.032.004 ô dữ liệu thô, nội suy 24.254 điểm METR-LA và 868 điểm PEMS-BAY, loại bỏ 551.048 và 521 dòng không khôi phục được để tập đầu ra không còn giá trị vận tốc lỗi, đồng thời kiểm soát chặt khoảng gián đoạn và bước nhảy DST trên lưới 5 phút."
    )
    b_concl.add_p(
        "Ở tầng thực nghiệm hiệu năng và ứng dụng, so sánh Pandas với PySpark trên PEMS-BAY ghi nhận PySpark nhanh hơn tại mốc 10 triệu dòng trên máy đo (nhanh hơn 1,40× ở phép GroupBy), còn tại 16,94 triệu dòng Pandas vượt giới hạn bộ nhớ (≥ 3.216,8 MiB) trong khi PySpark hoàn tất sau 4,18 s với 2.185 MiB RAM. Với bài toán tìm kiếm tương đồng, FAISS HNSW (M = 32, efSearch = 64) đạt Recall@10 = 0,9965 ở 0,204 ms trên 6,28 triệu vector METR-LA (nhanh hơn Exact KNN 113×) và 0,9740 ở 0,516 ms trên 16,92 triệu vector PEMS-BAY (nhanh hơn 158×), duy trì xu hướng ổn định trên dữ liệu sạch GIGO lẫn đặc trưng đồ thị 24 chiều. Song song đó, đồ thị Ngã tư Hàng Xanh (20 nút, 37 cung, σ = 626,83 m) cùng 90 ngày dữ liệu mưa Open-Meteo đã được tích hợp trực quan lên Web Dashboard Streamlit và Folium."
    )

    b_concl.add_p("2. Hạn chế còn tồn tại", bold=True, space_before=6)
    b_concl.add_bullet(
        "",
        "Các phép đo Spark và đối chiếu hiệu năng mới thực hiện trên từng máy đơn đa lõi (4–16 CPU logic), chưa phản ánh đầy đủ độ trễ truyền mạng giữa nhiều nút tính toán hay phân phối khối HDFS trên cụm vật lý nhiều máy.",
    )
    b_concl.add_bullet(
        "",
        "Chưa có dữ liệu vận tốc giao thông thực tế cùng kỳ (08–11/2026) tại khu vực Hàng Xanh nên chuỗi thời tiết Open-Meteo mới dừng ở vai trò lớp bối cảnh GIS, chưa đủ điều kiện thực hiện hồi quy OLS đánh giá tác động của mưa lên tốc độ xe tại TP.HCM.",
    )
    b_concl.add_bullet(
        "",
        "Cài đặt gốc BucketedRandomProjectionLSH của Spark MLlib chỉ hỗ trợ khuếch đại OR (K = 1) và không có cấu trúc chỉ mục đồ thị, dẫn tới tỷ lệ ứng viên cao (82–90%) trên không gian 12 chiều và quá tải bộ nhớ khi nối theo lô trên 1,41 triệu vector.",
    )

    b_concl.add_p("3. Hướng phát triển tương lai", bold=True, space_before=6)
    b_concl.add_bullet(
        "",
        "Kết hợp Apache Kafka với Spark Structured Streaming và chỉ mục FAISS cập nhật gia tăng trên cụm nhiều máy (YARN hoặc Kubernetes) để chuyển từ xử lý lô sang cảnh báo ùn tắc gần thời gian thực.",
    )
    b_concl.add_bullet(
        "",
        "Bổ sung dữ liệu vận tốc theo cung đường từ camera giao thông hoặc API đô thị TP.HCM gắn lên 37 cung của đồ thị Hàng Xanh, từ đó chạy hồi quy OLS định lượng ảnh hưởng của cường độ mưa theo đúng điều kiện đồng bộ không - thời gian.",
    )
    b_concl.add_bullet(
        "",
        "Khai thác trực tiếp dữ liệu Parquet sạch và ma trận trọng số Gaussian W làm đầu vào cho các mô hình dự báo đa bước như DCRNN hoặc Graph WaveNet, kết hợp kết quả truy vấn mẫu hình ùn tắc lịch sử từ FAISS HNSW làm đặc trưng tham khảo.",
    )

    # ==========================================================================
    # H. TÀI LIỆU THAM KHẢO (CHUẨN IEEE)
    # ==========================================================================
    b_refs = SectionBuilder(doc, None)
    refs = [
        "[1] Y. Li, R. Yu, C. Shahabi, and Y. Liu, \"Diffusion convolutional recurrent neural network: Data-driven traffic forecasting,\" in Proc. Int. Conf. Learning Representations (ICLR), Vancouver, BC, Canada, 2018.",
        "[2] M. Zaharia, R. S. Xin, P. Wendell, T. Das, M. Armbrust, A. Dave, X. Meng, J. Rosen, S. Venkataraman, M. J. Franklin, A. Ghodsi, J. Gonzalez, S. Shenker, and I. Stoica, \"Apache Spark: A unified engine for big data processing,\" Communications of the ACM, vol. 59, no. 11, pp. 56–65, Nov. 2016. DOI: 10.1145/2934664.",
        "[3] P. Indyk and R. Motwani, \"Approximate nearest neighbors: Towards removing the curse of dimensionality,\" in Proc. 30th Annu. ACM Symp. Theory of Computing (STOC), Dallas, TX, USA, 1998, pp. 604–613. DOI: 10.1145/276698.276876.",
        "[4] J. Johnson, M. Douze, and H. Jégou, \"Billion-scale similarity search with GPUs,\" IEEE Transactions on Big Data, vol. 7, no. 3, pp. 535–547, Jul.–Sep. 2021. DOI: 10.1109/TBDATA.2019.2921572.",
        "[5] G. Boeing, \"OSMnx: New methods for acquiring, constructing, analyzing, and visualizing complex street networks,\" Computers, Environment and Urban Systems, vol. 65, pp. 126–139, Sep. 2017. DOI: 10.1016/j.compenvurbsys.2017.05.004.",
        "[6] J. Dean and S. Ghemawat, \"MapReduce: Simplified data processing on large clusters,\" Communications of the ACM, vol. 51, no. 1, pp. 107–113, Jan. 2008. DOI: 10.1145/1327452.1327492.",
        "[7] M. Zaharia, M. Chowdhury, T. Das, A. Dave, J. Ma, M. McCauley, M. J. Franklin, S. Shenker, and I. Stoica, \"Resilient distributed datasets: A fault-tolerant abstraction for in-memory cluster computing,\" in Proc. 9th USENIX Symp. Networked Systems Design and Implementation (NSDI), San Jose, CA, USA, 2012, pp. 15–28.",
        "[8] M. Armbrust, R. S. Xin, C. Lian, Y. Huai, D. Liu, J. K. Bradley, X. Meng, T. Kaftan, M. J. Franklin, A. Ghodsi, and M. Zaharia, \"Spark SQL: Relational data processing in Spark,\" in Proc. ACM SIGMOD Int. Conf. Management of Data, Melbourne, Australia, 2015, pp. 1383–1394. DOI: 10.1145/2723372.2742797.",
        "[9] T. Neumann, \"Efficiently compiling efficient query plans for modern hardware,\" Proc. VLDB Endowment, vol. 4, no. 9, pp. 539–550, 2011. DOI: 10.14778/2002938.2002940.",
        "[10] S. Melnik, A. Gubarev, J. J. Long, G. Romer, S. Shivakumar, M. Tolton, and T. Vassilakis, \"Dremel: Interactive analysis of web-scale datasets,\" Proc. VLDB Endowment, vol. 3, no. 1–2, pp. 330–339, 2010. DOI: 10.14778/1920841.1920886.",
        "[11] A. Gionis, P. Indyk, and R. Motwani, \"Similarity search in high dimensions via hashing,\" in Proc. 25th Int. Conf. Very Large Data Bases (VLDB), Edinburgh, Scotland, 1999, pp. 518–529.",
        "[12] M. Datar, N. Immorlica, P. Indyk, and V. S. Mirrokni, \"Locality-sensitive hashing scheme based on p-stable distributions,\" in Proc. 20th Annu. Symp. Computational Geometry (SoCG), Brooklyn, NY, USA, 2004, pp. 253–262. DOI: 10.1145/997817.997857.",
        "[13] M. S. Charikar, \"Similarity estimation techniques from rounding algorithms,\" in Proc. 34th Annu. ACM Symp. Theory of Computing (STOC), Montréal, Canada, 2002, pp. 380–388. DOI: 10.1145/509907.509965.",
        "[14] Y. A. Malkov and D. A. Yashunin, \"Efficient and robust approximate nearest neighbor search using hierarchical navigable small world graphs,\" IEEE Transactions on Pattern Analysis and Machine Intelligence, vol. 42, no. 4, pp. 824–836, Apr. 2020. DOI: 10.1109/TPAMI.2018.2889473.",
        "[15] M. Aumüller, E. Bernhardsson, and A. Faithfull, \"ANN-Benchmarks: A benchmarking tool for approximate nearest neighbor algorithms,\" Information Systems, vol. 87, Art. no. 101374, Jan. 2020. DOI: 10.1016/j.is.2019.02.006.",
        "[16] S. Kwak, \"PEMS-BAY and METR-LA in csv\" [Dataset], Zenodo, 2020. DOI: 10.5281/zenodo.5146275. [Online]. Available: https://zenodo.org/records/5146275",
        "[17] P. Zippenfenig, \"Open-Meteo.com Weather API (Historical Weather API),\" Zenodo, 2023. DOI: 10.5281/zenodo.7970649. [Online]. Available: https://open-meteo.com/en/docs/historical-weather-api",
        "[18] OpenStreetMap Contributors, \"OpenStreetMap road network dataset (Ho Chi Minh City & Los Angeles),\" 2026. [Online]. Available: https://www.openstreetmap.org",
        "[19] Apache Software Foundation, \"Apache Parquet Format and Documentation,\" 2026. [Online]. Available: https://parquet.apache.org/docs/",
        "[20] Apache Software Foundation, \"Apache Spark 3.5 Documentation (Spark SQL, DataFrames, Datasets, and MLlib),\" 2026. [Online]. Available: https://spark.apache.org/docs/3.5.9/",
    ]
    for ref in refs:
        p = b_refs.add_p(ref, space_before=2, space_after=4, align=WD_ALIGN_PARAGRAPH.LEFT, font_size=12, line_spacing=1.15)
        p.paragraph_format.left_indent = Inches(0.35)
        p.paragraph_format.first_line_indent = Inches(-0.35)

    doc.save(str(DOCX_PATH))
    print("SUCCESS: Populated full academic content into", DOCX_PATH)

    # Cập nhật Mục lục, Danh mục Hình/Bảng và kiểm tra số trang thực tế qua Word COM
    def _run_word_com_ps(collect_captions: bool, export_pdf_path: Path | None = None) -> dict:
        import json
        import subprocess
        import tempfile

        ps_body = r"""
param(
    [Parameter(Mandatory=$true)][string]$DocxPath,
    [Parameter(Mandatory=$true)][string]$OutJson,
    [int]$CollectCaptions = 1,
    [string]$ExportPdfPath = ""
)
$ErrorActionPreference = "Stop"
$word = $null
$wdoc = $null
try {
    $word = New-Object -ComObject Word.Application
    $word.Visible = $false
    $word.DisplayAlerts = 0
    $wdoc = $word.Documents.Open($DocxPath)
    $wdoc.Repaginate()
    foreach ($toc in $wdoc.TablesOfContents) {
        $toc.Update()
    }
    $wdoc.Fields.Update() | Out-Null
    $wdoc.Repaginate()
    foreach ($toc in $wdoc.TablesOfContents) {
        $toc.UpdatePageNumbers()
    }
    $wdoc.Repaginate()

    $figs = New-Object System.Collections.ArrayList
    $tbls = New-Object System.Collections.ArrayList
    if ($CollectCaptions -eq 1) {
        $rng = $wdoc.Content
        $rng.Find.ClearFormatting()
        $rng.Find.Style = $wdoc.Styles.Item("Caption")
        $rng.Find.Text = ""
        $rng.Find.Forward = $true
        $rng.Find.Wrap = 0
        while ($rng.Find.Execute()) {
            $txt = $rng.Text.Trim().Replace("`r", "")
            $pg = [int]$rng.Information(1)
            if ($txt.StartsWith("Hình ")) {
                [void]$figs.Add(@{ text = $txt; page = $pg })
            } elseif ($txt.StartsWith("Bảng ")) {
                [void]$tbls.Add(@{ text = $txt; page = $pg })
            }
            if ($rng.Start -eq $rng.End) { break }
            $rng.Collapse(0)
        }
    }

    $chapters = New-Object System.Collections.ArrayList
    foreach ($styleName in @("Title", "Heading 1")) {
        $rng = $wdoc.Content
        $rng.Find.ClearFormatting()
        $rng.Find.Style = $wdoc.Styles.Item($styleName)
        $rng.Find.Text = ""
        $rng.Find.Forward = $true
        $rng.Find.Wrap = 0
        while ($rng.Find.Execute()) {
            $txt = $rng.Text.Trim().Replace("`r", "")
            $pg = [int]$rng.Information(1)
            $num = $rng.ListFormat.ListString
            $label = if ($num) { "$num $txt" } else { $txt }
            if ($styleName -eq "Heading 1" -or $txt -in @("MỞ ĐẦU", "KẾT LUẬN & HƯỚNG PHÁT TRIỂN", "TÀI LIỆU THAM KHẢO")) {
                [void]$chapters.Add(@{ label = $label.Trim(); page = $pg })
            }
            if ($rng.Start -eq $rng.End) { break }
            $rng.Collapse(0)
        }
    }

    $lastPg = [int]$wdoc.Paragraphs.Item($wdoc.Paragraphs.Count).Range.Information(1)
    $endPg = [int]$wdoc.Content.Information(3)
    $totalPages = [Math]::Max($lastPg, $endPg)
    $wdoc.Save()

    if ($ExportPdfPath -ne "") {
        # 17 = wdExportFormatPDF, CreateBookmarks = 1 (wdExportCreateHeadingBookmarks)
        $wdoc.ExportAsFixedFormat($ExportPdfPath, 17, $false, 0, 0, 1, 1, 0, $true, $true, 1)
    }

    @{
        total_pages = $totalPages
        figs = $figs
        tbls = $tbls
        chapters = $chapters
    } | ConvertTo-Json -Depth 4 | Set-Content -Path $OutJson -Encoding UTF8
} finally {
    if ($wdoc -ne $null) { $wdoc.Close($false) }
    if ($word -ne $null) { $word.Quit() }
}
"""
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            ps_path = tmp / "update_word.ps1"
            json_path = tmp / "word_meta.json"
            ps_path.write_text(ps_body, encoding="utf-8-sig")
            cmd = [
                "powershell",
                "-NoProfile",
                "-ExecutionPolicy",
                "Bypass",
                "-File",
                str(ps_path),
                "-DocxPath",
                str(DOCX_PATH.resolve()),
                "-OutJson",
                str(json_path),
                "-CollectCaptions",
                "1" if collect_captions else "0",
            ]
            if export_pdf_path is not None:
                cmd.extend(["-ExportPdfPath", str(export_pdf_path.resolve())])
            proc = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=180,
            )
            if proc.returncode != 0 or not json_path.exists():
                raise RuntimeError(proc.stderr.strip() or proc.stdout.strip() or "PowerShell Word COM failed")
            return json.loads(json_path.read_text(encoding="utf-8-sig"))

    def _run_word_com_pywin(collect_captions: bool, export_pdf_path: Path | None = None) -> dict:
        import win32com.client

        word = win32com.client.Dispatch("Word.Application")
        word.Visible = False
        word.DisplayAlerts = 0
        wdoc = None
        try:
            wdoc = word.Documents.Open(str(DOCX_PATH.resolve()))
            wdoc.Repaginate()
            for toc in wdoc.TablesOfContents:
                toc.Update()
            wdoc.Fields.Update()
            wdoc.Repaginate()
            for toc in wdoc.TablesOfContents:
                toc.UpdatePageNumbers()
            wdoc.Repaginate()

            figs: list[dict[str, object]] = []
            tbls: list[dict[str, object]] = []
            chapters: list[dict[str, object]] = []
            for i in range(1, wdoc.Paragraphs.Count + 1):
                p = wdoc.Paragraphs(i)
                style = str(p.Style.NameLocal)
                txt = p.Range.Text.strip().replace("\r", "")
                pg = int(p.Range.Information(1))
                if collect_captions and style == "Caption" and txt:
                    if txt.startswith("Hình "):
                        figs.append({"text": txt, "page": pg})
                    elif txt.startswith("Bảng "):
                        tbls.append({"text": txt, "page": pg})
                if style == "Heading 1" or (style == "Title" and txt in ("MỞ ĐẦU", "KẾT LUẬN & HƯỚNG PHÁT TRIỂN", "TÀI LIỆU THAM KHẢO")):
                    chapters.append({"label": f"{p.Range.ListFormat.ListString} {txt}".strip(), "page": pg})

            total_pages = max(
                int(wdoc.Paragraphs(wdoc.Paragraphs.Count).Range.Information(1)),
                int(wdoc.Content.Information(3)),
            )
            wdoc.Save()
            if export_pdf_path is not None:
                wdoc.ExportAsFixedFormat(str(export_pdf_path.resolve()), 17, False, 0, 0, 1, 1, 0, True, True, 1)
            return {"total_pages": total_pages, "figs": figs, "tbls": tbls, "chapters": chapters}
        finally:
            if wdoc is not None:
                wdoc.Close(False)
            word.Quit()

    def _sync_word_com(runner, label: str):
        prev_entries: tuple[list[tuple[str, int]], list[tuple[str, int]]] | None = None
        for _ in range(3):
            meta = runner(collect_captions=True, export_pdf_path=None)
            fig_entries = [(item["text"], int(item["page"])) for item in meta.get("figs", [])]
            tbl_entries = [(item["text"], int(item["page"])) for item in meta.get("tbls", [])]
            cur_entries = (fig_entries, tbl_entries)
            update_lists_with_pages(DOCX_PATH, fig_entries, tbl_entries)
            if cur_entries == prev_entries:
                break
            prev_entries = cur_entries

        final_meta = runner(collect_captions=False, export_pdf_path=PDF_PATH)
        toc_stats = verify_docx_toc_integrity(DOCX_PATH)
        print(
            f"WORD TOC, LISTS & PDF UPDATED ({label}) | Total pages: {final_meta['total_pages']} "
            f"| Figures: {len(fig_entries)}, Tables: {len(tbl_entries)} "
            f"| TOC bookmarks: {toc_stats['defined_toc_bookmarks']} (0 errors)"
        )
        print("EXPORTED PDF:", PDF_PATH)
        for ch in final_meta.get("chapters", []):
            print(f"  - {ch['label']}: page {ch['page']}")

    try:
        import win32com.client  # noqa: F401
        _sync_word_com(_run_word_com_pywin, "win32com")
        sync_to_submission()
    except Exception as exc_pywin:
        if os.name == "nt":
            try:
                _sync_word_com(_run_word_com_ps, "PowerShell COM")
                sync_to_submission()
                return
            except Exception as exc_ps:
                print(f"Word COM update skipped ({exc_pywin}; {exc_ps})")
        else:
            print("Word COM update skipped:", exc_pywin)

        doc2 = docx.Document(str(DOCX_PATH))
        fig_caps = [
            p.text.strip()
            for p in doc2.paragraphs
            if p.style and p.style.name == "Caption" and p.text.strip().startswith("Hình ")
        ]
        tbl_caps = [
            p.text.strip()
            for p in doc2.paragraphs
            if p.style and p.style.name == "Caption" and p.text.strip().startswith("Bảng ")
        ]
        idx_fig_title = find_idx(doc2, lambda p: p.text.strip() == "DANH MỤC HÌNH VẼ")
        idx_tbl_title = find_idx(doc2, lambda p: p.text.strip() == "DANH MỤC BẢNG")
        idx_abbr_title = find_idx(doc2, lambda p: p.text.strip() == "DANH MỤC TỪ VIẾT TẮT")

        anchor_abbr_list = clear_between(doc2, idx_tbl_title, idx_abbr_title)
        anchor_tbl_list = clear_between(doc2, idx_fig_title, idx_tbl_title)

        def add_fallback_rows(builder: SectionBuilder, captions: list[str]):
            for cap_txt in captions:
                p = builder.add_p("", style="Normal", space_before=2, space_after=2, align=WD_ALIGN_PARAGRAPH.LEFT, font_size=12.5, line_spacing=1.15)
                r1 = p.add_run(f"{cap_txt} ")
                r1.font.name = "Times New Roman"
                r1.font.size = Pt(12.5)
                r2 = p.add_run("(Cập nhật số trang trong Word)")
                r2.font.name = "Times New Roman"
                r2.font.size = Pt(12.5)
                r2.italic = True

        add_fallback_rows(SectionBuilder(doc2, anchor_tbl_list), fig_caps)
        add_fallback_rows(SectionBuilder(doc2, anchor_abbr_list), tbl_caps)
        doc2.save(str(DOCX_PATH))
        print(f"DANH MỤC TẠM | Hình: {len(fig_caps)}, Bảng: {len(tbl_caps)}")
        print("Cập nhật mục lục, số trang và xuất PDF trước khi đồng bộ gói nộp.")


if __name__ == "__main__":
    build_report()
