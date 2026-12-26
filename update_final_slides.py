"""Tạo bộ slide báo cáo 26 trang chuẩn học thuật UIT từ deck nguồn 26 slide (Nhóm 11).

Chạy lặp lại an toàn (idempotent) từ deck nguồn trong `05_report_slides/source/`:
- Kế thừa theme nền UIT, bố cục học thuật tối giản (nền trắng, phân cấp chữ rõ ràng,
  không lạm dụng hộp thẻ màu pastel, cỡ chữ dễ đọc khi trình chiếu).
- Đánh số Hình (Hình 1 – Hình 12b) và Bảng (Bảng 1 – Bảng 7) liên tục theo thứ tự slide.
- Đồng bộ đơn vị bộ nhớ MiB, công thức kích thước bộ nhớ, định nghĩa vector +graph 24D
  và phân tách rạch ròi giữa stress-test mật độ cao (stride=1) và đánh giá chia thời gian.
"""
from __future__ import annotations

from io import BytesIO
from pathlib import Path

from PIL import Image
from pptx import Presentation
from pptx.dml.color import RGBColor
from pptx.enum.shapes import MSO_SHAPE
from pptx.enum.text import MSO_ANCHOR, PP_ALIGN
from pptx.util import Inches, Pt

BASE_DIR = Path(__file__).resolve().parent
PPTX_PATH = BASE_DIR / "Khung Slide Báo cáo Phân tích dữ liệu lớn.pptx"
SOURCE_PPTX_PATH = BASE_DIR / "05_report_slides/source/Khung Slide Báo cáo Phân tích dữ liệu lớn 26 slide.pptx"
ALL_SLIDES = tuple(range(1, 27))
KEEP_SLIDES = ALL_SLIDES

FIG_1_1 = BASE_DIR / "05_report_slides/figures/fig_1_1_pipeline_architecture.png"
FIG_2_1 = BASE_DIR / "05_report_slides/figures/fig_2_1_hang_xanh_gaussian_graph.png"
FIG_3_1 = BASE_DIR / "05_report_slides/figures/fig_3_1_gigo_and_weather_context.png"
FIG_3_5 = BASE_DIR / "05_report_slides/figures/fig_3_5_spark_tuning_scaling.png"
FIG_3_6 = BASE_DIR / "05_report_slides/figures/fig_3_6_knn_lsh_faiss_tradeoff.png"
FIG_3_8_24D = BASE_DIR / "05_report_slides/figures/fig_3_8_graph24d_comparison.png"
FIG_KB2_TIME = BASE_DIR / "03_benchmarks_similarity/figures/benchmark_pems_bay_wall_time.png"
FIG_KB2_RAM = BASE_DIR / "03_benchmarks_similarity/figures/benchmark_pems_bay_peak_ram.png"
FIG_KB3_K7 = BASE_DIR / "03_benchmarks_similarity/figures/knn_lsh_faiss_recall_latency.png"

FIG_DASH_GIS_HX = BASE_DIR / "04_hcm_dashboard/nghiem_thu_anh/02a_gis_hang_xanh.png"
FIG_DASH_WEATHER = BASE_DIR / "04_hcm_dashboard/nghiem_thu_anh/02c_gis_thoi_tiet.png"
FIG_DASH_LSH_CLEAN = BASE_DIR / "04_hcm_dashboard/nghiem_thu_anh/05_lsh_ann_stride1_pems_bay_sach.png"

FOOTER_TEXT = "Trường Đại học Công nghệ Thông tin, ĐHQG-HCM | Nhóm 11 - Phân tích dữ liệu lớn"
TAG_FIG_PREFIX = "N11_FIG_"
TAG_FOOTER = "N11_FOOTER"
TAG_SLIDENUM = "N11_SLIDENUM"
TAG_CUSTOM_PREFIX = "N11_"

# Bảng màu học thuật tối giản theo chuẩn UIT Navy
C_NAVY = RGBColor(0x1B, 0x36, 0x5D)
C_TEAL = RGBColor(0x0F, 0x76, 0x6E)
C_SLATE = RGBColor(0x33, 0x41, 0x55)
C_DARK = RGBColor(0x1E, 0x29, 0x3B)
C_MUTED = RGBColor(0x47, 0x55, 0x69)
C_LINE = RGBColor(0xCB, 0xD5, 0xE1)
C_SOFT = RGBColor(0xF8, 0xFA, 0xFC)
C_ROW_ALT = RGBColor(0xF1, 0xF5, 0xF9)
C_WHITE = RGBColor(0xFF, 0xFF, 0xFF)
C_ACCENT_WARN = RGBColor(0x9A, 0x34, 0x12)

REFS_COL1 = [
    ("[1]", " Li, Yu, Shahabi & Liu (2018), Diffusion Convolutional Recurrent Neural Network: Data-Driven Traffic Forecasting, ICLR."),
    ("[2]", " Zaharia et al. (2016), Apache Spark: A Unified Engine for Big Data Processing, CACM, 59(11), 56–65."),
    ("[3]", " Indyk & Motwani (1998), Approximate Nearest Neighbors: Towards Removing the Curse of Dimensionality, ACM STOC."),
    ("[4]", " Johnson, Douze & Jégou (2021), Billion-Scale Similarity Search with GPUs, IEEE Trans. Big Data, 7(3), 535–547."),
    ("[5]", " Boeing (2017), OSMnx: New Methods for Acquiring, Constructing, Analyzing, and Visualizing Complex Street Networks, CEUS, 65."),
    ("[6]", " Dean & Ghemawat (2008), MapReduce: Simplified Data Processing on Large Clusters, CACM, 51(1), 107–113."),
    ("[7]", " Zaharia et al. (2012), Resilient Distributed Datasets: A Fault-Tolerant Abstraction for In-Memory Cluster Computing, NSDI."),
    ("[8]", " Armbrust et al. (2015), Spark SQL: Relational Data Processing in Spark, ACM SIGMOD."),
    ("[9]", " Neumann (2011), Efficiently Compiling Efficient Query Plans for Modern Hardware, PVLDB, 4(9), 539–550."),
    ("[10]", " Melnik et al. (2010), Dremel: Interactive Analysis of Web-Scale Datasets, PVLDB, 3(1–2), 330–339."),
]

REFS_COL2 = [
    ("[11]", " Gionis, Indyk & Motwani (1999), Similarity Search in High Dimensions via Hashing, VLDB, 518–529."),
    ("[12]", " Datar, Immorlica, Indyk & Mirrokni (2004), Locality-Sensitive Hashing Scheme Based on p-Stable Distributions, SoCG."),
    ("[13]", " Charikar (2002), Similarity Estimation Techniques from Rounding Algorithms, ACM STOC, 380–388."),
    ("[14]", " Malkov & Yashunin (2020), Efficient and Robust ANN Search Using HNSW Graphs, IEEE TPAMI, 42(4), 824–836."),
    ("[15]", " Aumüller, Bernhardsson & Faithfull (2020), ANN-Benchmarks: A Benchmarking Tool for ANN Algorithms, Info. Systems, 87."),
    ("[16]", " S. Kwak (2020), PEMS-BAY and METR-LA in csv, Zenodo, doi:10.5281/zenodo.5146275."),
    ("[17]", " Zippenfenig (2023), Open-Meteo.com Weather API (Historical Weather API), Zenodo, DOI: 10.5281/zenodo.7970649."),
    ("[18]", " OpenStreetMap Contributors (2026), OpenStreetMap road network dataset (Ho Chi Minh City & Los Angeles)."),
    ("[19]", " Apache Software Foundation (2026), Apache Parquet Format and Documentation, parquet.apache.org."),
    ("[20]", " Apache Software Foundation (2026), Apache Spark 3.5 Documentation (Spark SQL, DataFrames & MLlib)."),
]

SLIDE_5_TABLE = {
    "headers": ["Đặc trưng 5V", "Biểu hiện cụ thể trên bài toán giao thông"],
    "rows": [
        ["Volume (Dung lượng)", "24.032.004 bản ghi vận tốc: 16,94M dòng từ 325 cảm biến PEMS-BAY và 7,09M dòng từ 207 cảm biến METR-LA."],
        ["Velocity (Tốc độ)", "Tần suất lấy mẫu là 5 phút, tương ứng 12 mốc mỗi giờ khi đủ dữ liệu. Pipeline xử lý lịch sử theo lô."],
        ["Variety (Đa dạng)", "Kết hợp 4 dạng dữ liệu: chuỗi thời gian Parquet (NTZ), đồ thị có hướng GraphML, JSON API thời tiết Open-Meteo và chỉ mục vector R¹², R²⁴."],
        ["Veracity (Độ tin cậy)", "METR-LA mất tín hiệu 8,11% (575.302 ô 0.0); PEMS-BAY có 521 ô 0.0, 868 điểm > 80 mph và 1 giờ khuyết do đổi giờ mùa hè (DST)."],
        ["Value (Giá trị)", "Tìm lại các giờ có diễn biến vận tốc tương tự và cung cấp Parquet sạch. Nhánh GIS cho phép xem mạng đường và bối cảnh thời tiết Hàng Xanh."],
    ],
    "col_widths": [2.55, 9.10],
    "top_in": 1.25,
    "height_in": 5.30,
    "font_pt": 13.0,
    "header_pt": 13.5,
}

SLIDE_6_TABLE = {
    "headers": ["Tiêu chí", "Li et al. [1]", "Zaharia [2]", "Indyk [3]", "Johnson [4]", "Boeing [5]", "Nhóm 11 (2026)"],
    "rows": [
        ["Trọng tâm", "Dự báo DCRNN", "Hạ tầng Spark", "Lý thuyết LSH", "Chỉ mục FAISS", "Đồ thị OSMnx", "Big Data + LSH/ANN + TP.HCM"],
        ["Quy mô", "7M–17M dòng", "Petabytes", "Vector đa chiều", "Hàng tỷ vector", "Đồ thị đô thị", "1M–17M dòng & 20 nút HCM"],
        ["Lưu trữ", "HDF5 / Pickle", "Spark SQL [8] đọc Parquet", "Bảng băm", "IVF-PQ (GPU)", "GraphML", "Parquet phân vùng year_month"],
        ["Phân tán", "Không", "Có (cụm Spark)", "Không", "Đơn node CPU/GPU", "Không", "PySpark đa lõi + Arrow"],
        ["Tìm kiếm", "Không", "Không", "LSH lý thuyết", "IVF-PQ (GPU)", "Không", "Exact vs. LSH vs. HNSW/IVF"],
        ["Thực địa VN", "Không (Mỹ)", "Không", "Không", "Không", "Không", "Ngã tư Hàng Xanh + thời tiết"],
    ],
    "col_widths": [1.35, 1.55, 1.70, 1.55, 1.70, 1.55, 2.25],
    "top_in": 1.48,
    "height_in": 4.65,
    "font_pt": 11.8,
    "header_pt": 12.2,
    "note": "Chú thích: Spark SQL/Parquet theo Armbrust et al. [8]; đồ thị HNSW trong FAISS theo Malkov & Yashunin [14].",
}

SLIDE_14_TABLE = {
    "headers": ["Tiêu chí", "Exact KNN\n(Flat fp32 + refine fp64)", "Spark BRP-LSH", "FAISS IVF-PQ", "FAISS HNSW"],
    "rows": [
        ["Truy vấn", "Quét N vector", "Lọc ứng viên rồi tính L2", "So tâm rồi quét mã PQ", "Duyệt đồ thị đa tầng"],
        ["Lập chỉ mục", "Nạp vector (O(N · d))", "Tính L phép chiếu", "Huấn luyện IVF và PQ", "Chèn nút và nối láng giềng"],
        ["Bộ nhớ chỉ mục", "4Nd byte\n(lưu fp32, tinh lọc fp64)", "Vector + L bảng băm\nphân tán", "≈ N(m + 8) byte\n(mã PQ + 8B ID)", "≈ N(4d + 8M) byte"],
        ["Chất lượng", "Recall đo được 1,0000", "Phụ thuộc độ rộng thùng và L", "Phụ thuộc số ô và sai số PQ", "Phụ thuộc M, efC, efS"],
        ["Vai trò", "Đối chứng độ trễ", "So sánh kiểu băm", "Giảm dung lượng chỉ mục", "Ưu tiên độ trễ thấp"],
    ],
    "col_widths": [1.80, 2.50, 2.45, 2.55, 2.35],
    "top_in": 2.68,
    "height_in": 3.55,
    "font_pt": 11.5,
    "header_pt": 11.5,
    "note": "N: số vector, d: số chiều, L: số bảng băm, m: số đoạn PQ, M: tham số nối láng giềng.",
}

SLIDE_15_TABLE = {
    "headers": ["Nguồn dữ liệu", "Quy mô & Tần suất", "Lưu trữ & Nén", "Đặc điểm chính"],
    "rows": [
        [
            "METR-LA\n(Los Angeles, 2012)",
            "207 cảm biến × 34.272 mốc\n= 7.094.304 dòng (5 phút)",
            "69,4 MiB CSV →\n9,8 MiB Parquet (7,11×)",
            "8,11% giá trị 0.0 (575.302 ô mất tín hiệu);\ndùng cho Kịch bản 1 và 3 (6,28M vector)",
        ],
        [
            "PEMS-BAY\n(San Francisco, 2017)",
            "325 cảm biến × 52.116 mốc\n= 16.937.700 dòng (5 phút)",
            "81,8 MiB CSV →\n25,4 MiB Parquet (3,22×)",
            "99,99% hợp lệ, 868 điểm > 80 mph, 1 giờ DST;\ndùng cho Kịch bản 1, 2 và 3 (16,92M vector)",
        ],
        [
            "Đồ thị Hàng Xanh\n(OSMnx, TP.HCM)",
            "20 nút giao (HX_01–HX_20)\n37 cung (9 cung 1 chiều)",
            "CSV / GraphML\n(UTM 48N, σ = 626,83 m)",
            "Tổng dài 12.706,71 m, ma trận W 33,8% khác 0;\ndùng cho Kịch bản 4 và bản đồ GIS",
        ],
        [
            "Open-Meteo\n(Hàng Xanh, 2026)",
            "90 ngày × 24 giờ\n= 2.160 bản ghi (UTC+7)",
            "CSV 4 biến khí tượng\n(mưa, nhiệt, ẩm, gió)",
            "Trung bình 27,81°C, ẩm 82,51%, mưa 696,5 mm;\nlớp bối cảnh thời tiết cho khu vực Hàng Xanh",
        ],
    ],
    "col_widths": [2.35, 2.95, 2.45, 3.90],
    "top_in": 1.48,
    "height_in": 4.75,
    "font_pt": 12.2,
    "header_pt": 13.0,
    "note": "Nguồn: Zenodo 5146275 [16] (TIMESTAMP_NTZ), OpenStreetMap [18] và Open-Meteo Historical API [17] (UTC+7).",
}

SLIDE_16_TABLE = {
    "headers": ["Tập dữ liệu", "Cách chuyển về Driver", "Thời gian", "RAM đỉnh (MiB)"],
    "rows": [
        ["METR-LA (6,28M)", "toPandas() cột mảng (cũ)", "53,0 s", "6.265"],
        ["METR-LA (6,28M)", "Parquet trung gian + PyArrow", "22,8 s", "3.422"],
        ["PEMS-BAY (16,92M)", "toPandas() cột mảng (cũ)", "OOM Heap", "Tràn RAM"],
        ["PEMS-BAY (16,92M)", "Parquet trung gian (driver 2g)", "51,4 s", "3.893"],
    ],
    "col_widths": [1.65, 2.10, 0.90, 1.05],
}

SLIDE_17_TABLE = {
    "headers": ["Chỉ số (532 cảm biến)", "METR-LA", "PEMS-BAY"],
    "rows": [
        ["Dòng vào → sau làm sạch", "7.094.304 → 6.543.256", "16.937.700 → 16.937.179"],
        ["Điểm nội suy (≤ 3 bước)", "24.254", "868 (521 zero + 347)"],
        ["Dòng loại bỏ", "551.048 (0.0)", "521 (> 80 mph)"],
        ["Thời gian chạy PySpark", "37,72 s", "70,11 s"],
        ["Khoảng trống lưới 5 phút", "11.016 gap", "393 gap (3.900 DST)"],
        ["Cửa sổ 12 bước phục hồi", "+150.886", "+5.006"],
    ],
    "col_widths": [2.45, 1.65, 1.75],
}

SLIDE_20_TABLE = {
    "headers": ["Tập & Chiều", "Phương pháp", "Recall@10", "Trễ (ms)", "Index (MiB)"],
    "rows": [
        ["METR-LA 12D (473K)", "Spark LSH join (calib)", "0,9230", "758,34", "343,13"],
        ["METR-LA 24D (473K)", "Spark LSH join (calib)", "0,8820", "1.357,19", "386,48"],
        ["PEMS-BAY 12D (1,24M)", "Exact KNN (Flat+fp64)", "1,0000", "7,263", "56,84"],
        ["PEMS-BAY 12D (1,24M)", "FAISS HNSW (M=32, ef=64)", "0,9855", "0,116", "379,13"],
        ["PEMS-BAY 12D (1,24M)", "FAISS IVF-Flat (np=16)", "0,9970", "0,268", "66,38"],
        ["PEMS-BAY 12D (1,24M)", "FAISS IVF-PQ (M=4, np=16)", "0,5950", "0,292", "14,28"],
        ["PEMS-BAY 24D (1,24M)", "FAISS HNSW (M=32, ef=64)", "0,9950", "0,130", "435,98"],
        ["PEMS-BAY 24D (1,24M)", "FAISS IVF-Flat (np=16)", "0,9970", "0,273", "123,27"],
        ["PEMS-BAY 24D (1,24M)", "FAISS IVF-PQ (M=4, np=16)", "0,3750", "0,215", "14,35"],
    ],
    "col_widths": [1.80, 2.25, 0.95, 0.95, 1.05],
}

SLIDE_23_TABLE = {
    "headers": ["Mục tiêu", "Giải pháp triển khai", "Kết quả định lượng đạt được"],
    "rows": [
        [
            "1. Lưu trữ & Spark",
            "Parquet 6 cột (NTZ), phân vùng year_month, nén Snappy, tinh chỉnh 48p + Parquet tạm",
            "Nén 7,11× METR-LA (9,8 MiB) & 3,22× PEMS-BAY (25,4 MiB); giảm 34% RAM export (31–40% các tác vụ nặng); xuất trọn 16,92M vector",
        ],
        [
            "2. Kiểm toán & GIGO",
            "Kiểm toán lỗi 0.0 / ngoại lai, nội suy tuyến tính có chặn ≤ 3 bước, kiểm chứng độc lập 532 cảm biến",
            "Kiểm toán 24,03M ô; nội suy 24.254 (METR-LA) & 868 (PEMS-BAY); khớp 100% số dòng/cửa sổ, 0 giá trị tốc độ ngoài miền hợp lệ",
        ],
        [
            "3. Pandas vs. PySpark",
            "Đo cô lập Wall-clock Time & Peak RSS cây tiến trình từ 1M đến 16,94M dòng",
            "Trên máy đo: GroupBy nhanh hơn 1,40× ở 10M dòng. Rolling 16,94M: Pandas chạm trần RAM 3.200 MiB; PySpark xong trong 4,180 s.",
        ],
        [
            "4. KNN / LSH / ANN",
            "Khắc phục triệt tiêu float32 (center + refine_fp64); đo stress-test stride=1 và mở rộng temporal +graph 24D",
            "Stride=1: HNSW 0,204 ms (113×) và 0,516 ms (158×). PEMS-BAY 12D, chia theo thời gian: IVF-Flat Recall 0,997, chỉ mục bằng khoảng 1/5,7 của HNSW.",
        ],
        [
            "5. TP.HCM & Dashboard",
            "Đồ thị OSMnx Hàng Xanh, thời tiết Open-Meteo 90 ngày, Web Dashboard Streamlit/Folium 4 trang",
            "GIS: Hàng Xanh 14/15, cảm biến METR-LA 5/5, tổng 19/20. AppTest: 4/4 trang chạy không lỗi.",
        ],
    ],
    "col_widths": [2.15, 3.65, 5.85],
    "top_in": 1.40,
    "height_in": 5.30,
    "font_pt": 11.6,
    "header_pt": 12.5,
}

# Phân công liền mạch 4 thành viên (Hôn: 7, Khang: 6, Trung: 6, Duy: 7) để hạn chế đổi mic
SPEAKER_NOTES: dict[int, str] = {
    1: "Trình bày: Trần Hoàng Hôn\n- Chào hội đồng và GVHD TS. Hà Minh Tân.\n- Giới thiệu tên đề tài và 4 thành viên Nhóm 11.",
    2: "Trình bày: Trần Hoàng Hôn\n- Giới thiệu nhanh 4 phần của bài báo cáo: Mở đầu & kiến trúc, Phương pháp, Thực nghiệm & Dashboard, Kết luận.",
    3: "Trình bày: Trần Hoàng Hôn\n- Nêu 8,11% mất tín hiệu trên METR-LA, giới hạn RAM của tác vụ rolling và kết quả 0,516 ms của HNSW trên PEMS-BAY.\n- Chỉ đầu vào 12 mốc và đầu ra 10 cửa sổ tương đồng.",
    4: "Trình bày: Trần Hoàng Hôn\n- Tóm tắt 5 mục tiêu cụ thể của đồ án.\n- Làm rõ phạm vi: tập trung xử lý dữ liệu lớn và tìm kiếm tương đồng, không huấn luyện mô hình dự báo sâu (ST-GNN/LSTM); đầu ra là Parquet sạch và ma trận W cho giai đoạn mở rộng.",
    5: "Trình bày: Trần Hoàng Hôn\n- Gắn 5V với quy mô 24,03M dòng, tần suất 5 phút, các dạng dữ liệu, 575.302 ô 0.0 và khả năng tìm lại mẫu vận tốc lịch sử.",
    6: "Trình bày: Trần Hoàng Hôn\n- Đối chiếu 5 công trình nền tảng [1]–[5] để làm rõ vị trí của đồ án: kết hợp hạ tầng Spark/Parquet, đánh giá KNN/LSH/FAISS và ứng dụng GIS tại TP.HCM.",
    7: "Trình bày: Trần Hoàng Hôn\n- Tóm tắt 3 khoảng trống nghiên cứu và đi qua sơ đồ 3 tầng ở Hình 1.\n- Nhấn mạnh nhánh dữ liệu Mỹ (3A) và nhánh TP.HCM (3B) chạy độc lập, cùng đưa kết quả lên Dashboard 4 trang.",
    8: "Trình bày: Nguyễn Duy Khang\n- Giải thích lưu trữ cột Parquet (nén Snappy, phân vùng year_month, TIMESTAMP_NTZ) và sắp xếp (timestamp, sensor_id) giúp giảm dung lượng 7,11×.\n- Nêu cấu hình Spark 48 partitions + AQE + Kryo và cách xuất vector qua Parquet tạm + PyArrow để tránh tràn heap JVM.",
    9: "Trình bày: Phạm Thành Trung\n- Trình bày quy trình làm sạch 4 bước trên PySpark: chỉ nội suy tuyến tính khi khuyết tối đa 3 bước liên tiếp (t_b - t_a <= 20 phút).\n- Giải thích vì sao loại bỏ gap dài, bước nhảy DST và giữ nguyên các điểm tốc độ thấp theo IQR để không xóa nhầm ùn tắc thật.\n- Lưu ý nội suy 2 đầu là phi nhân quả, phù hợp xử lý dữ liệu lịch sử theo lô.",
    10: "Trình bày: Phạm Thành Trung\n- Trình bày mô hình hồi quy OLS và 4 điều kiện đồng bộ không–thời gian cần thỏa khi ghép dữ liệu mưa và tốc độ.\n- Nêu lý do tách hoàn toàn dữ liệu Mỹ (2012/2017) và thời tiết Hàng Xanh (2026), chỉ dùng Open-Meteo làm lớp bối cảnh GIS.",
    11: "Trình bày: Phạm Thành Trung\n- Giới thiệu đồ thị có hướng Hàng Xanh (20 nút, 37 cung trong đó 9 cung 1 chiều) và ma trận Gaussian W (σ = 626,83 m, 33,8% ô khác 0) ở Hình 2.\n- Nêu công thức ghép vector +graph 24D: nối 12 bước tự thân với 12 bước trung bình trọng số láng giềng 1-hop (bỏ tự vòng W_ii = 0).",
    12: "Trình bày: Nguyễn Duy Khang\n- Trình bày vector cửa sổ trượt 12D (span 55 phút) và độ phức tạp O(N·d) của tìm kiếm vét cạn.\n- Phân tích lỗi triệt tiêu số học float32 trong IndexFlatL2 (sai số ~2,4×10⁻³ mph² làm đảo top-10) và 3 bước khắc phục: đối chiếu float64, tịnh tiến center(), tinh lọc refine_fp64 trên 4k ứng viên.",
    13: "Trình bày: Nguyễn Duy Khang\n- Giải thích hàm băm p-ổn định và AND/OR trong lý thuyết. Nêu Spark dùng vector chiếu đơn vị và chỉ khuếch đại OR.\n- Trên bộ thử 12D, tỷ lệ ứng viên đạt 65–97% ở r = 2, 4, 8. Lượt similarity join cũ hết bộ nhớ tại 1,41M vector.",
    14: "Trình bày: Nguyễn Duy Khang\n- Tóm tắt cơ chế phân vùng Voronoi của IVF-Flat/IVF-PQ và đồ thị phân tầng HNSW.\n- Làm rõ bảng so sánh bộ nhớ: Exact KNN dùng Flat fp32 + refine fp64 nên tốn 4Nd byte; IVF-PQ ngoài m byte mã lượng tử còn tốn 8 byte int64 ID mỗi vector nên tốn xấp xỉ N(m + 8) byte.",
    15: "Trình bày: Phạm Thành Trung\n- Tổng hợp 4 nguồn dữ liệu thực nghiệm trong Bảng 3: METR-LA (9,8 MiB Parquet), PEMS-BAY (25,4 MiB Parquet), đồ thị Hàng Xanh và 90 ngày mưa Open-Meteo.",
    16: "Trình bày: Phạm Thành Trung\n- Trình bày 3 môi trường đo kiểm (nêu rõ máy mở rộng dùng PySpark 3.5.10).\n- Phân tích Hình 3 (tinh chỉnh 48 partitions giảm 25% thời gian và 34% RAM đỉnh ở export_windows) và Bảng 4 (Parquet trung gian + PyArrow giải quyết OOM trên 16,92M vector).",
    17: "Trình bày: Phạm Thành Trung\n- Trình bày kết quả Kịch bản 1 trên Hình 4 (phân bố mất tín hiệu 0.0 theo giờ trên METR-LA, đỉnh 10,45% lúc 00:00) và Bảng 5.\n- Khẳng định kết quả làm sạch khớp 100% khi kiểm chứng độc lập toàn bộ 532 cảm biến và vẫn cần ràng buộc span = 55 phút do còn gap dài.",
    18: "Trình bày: Vũ Văn Duy\n- Giới thiệu phép đo PEMS-BAY trên máy aarch64 và chi phí khởi động được ghi riêng.\n- Tại 10M, PySpark nhanh hơn Pandas cho GroupBy và rolling. Tại 16,94M, rolling của Pandas chạm ngân sách 3.200 MiB, PySpark hoàn tất trong 4,180 s. Mức tăng RSS được quan sát ở rolling 1M–10M dòng trên máy đo.",
    19: "Trình bày: Nguyễn Duy Khang\n- Trình bày Kịch bản 3 ở quy mô lớn (stride = 1): HNSW đạt 0,204 ms (113×) trên 6,28M METR-LA và 0,516 ms (158×) trên 16,92M PEMS-BAY.\n- Nhấn mạnh: stride = 1 chia ngẫu nhiên (chồng lấp 11/12 bước) là bài kiểm tra chịu tải độ trễ mật độ cao; slide kế tiếp trình bày phép đo chia theo thời gian có vùng đệm.",
    20: "Trình bày: Nguyễn Duy Khang\n- Trình bày thí nghiệm mở rộng trên dữ liệu sạch, stride = 12, chia theo thời gian (temporal) có vùng đệm giữa tập chỉ mục và tập truy vấn, kết hợp 50 truy vấn hiệu chỉnh ước lượng ngưỡng q0,95 cho Spark join.\n- Nêu 3 kết quả chính trên Bảng 6 và Hình 9: IVF-Flat đạt Recall 0,997, chỉ mục nhỏ hơn HNSW 5,7×. IVF-PQ ở nprobe=16 đạt Recall 0,595 (12D) và 0,375 (24D). HNSW 24D đạt 0,995 ở 0,130 ms, chỉ mục tăng 15%.",
    21: "Trình bày: Vũ Văn Duy\n- Hàng Xanh đạt 14/15 tiêu chí, cảnh báo ở HX_20. Kiểm tra cảm biến METR-LA đạt 5/5. Chín cung một chiều được đối chiếu với OpenStreetMap.\n- Dữ liệu 90 ngày có 88 ngày mưa (696,5 mm). Các giờ mưa từ 2,0 mm/h trở lên tập trung vào 13:00–17:00.",
    22: "Trình bày: Vũ Văn Duy\n- Giới thiệu 4 trang Streamlit và Folium. Trang benchmark và LSH/ANN đọc CSV kết quả, trang GIS đọc CSV nút, cung và thời tiết.\n- Chỉ vào các trạng thái mem_limit, OOM hoặc skipped và hai màn hình Hình 12a–12b.",
    23: "Trình bày: Vũ Văn Duy\n- Tổng kết 5 mục tiêu đã hoàn thành theo Bảng 7, nhấn mạnh các con số chốt cho lưu trữ Parquet, GIGO, mốc đảo chiều 10M dòng, đánh đổi HNSW/IVF-Flat và sản phẩm GIS TP.HCM.",
    24: "Trình bày: Vũ Văn Duy\n- Trình bày 3 hạn chế hiện tại (Spark chạy local[*], giới hạn K = 1 của BRP-LSH, chưa có chuỗi tốc độ thực địa tại Hàng Xanh) cùng 3 hướng mở rộng tương ứng (cụm đa node + Kafka với lọc nhân quả, chỉ mục lai IVF-PQ + refine, tích hợp ST-GNN).",
    25: "Trình bày: Vũ Văn Duy\n- Điểm qua 20 tài liệu tham khảo chính gồm 15 công trình nền tảng [1]–[15] và 5 nguồn dữ liệu, tài liệu kỹ thuật chính thức [16]–[20].",
    26: "Trình bày: Vũ Văn Duy\n- Thay mặt Nhóm 11 cảm ơn GVHD TS. Hà Minh Tân và hội đồng, mời đặt câu hỏi phản biện.",
}


def find_title_and_body(slide):
    text_shapes = [
        sh for sh in slide.shapes
        if sh.has_text_frame and not sh.name.startswith(TAG_CUSTOM_PREFIX)
    ]
    main_shapes = [sh for sh in text_shapes if sh.top < Inches(6.8)]
    main_shapes.sort(key=lambda s: s.top)
    if len(main_shapes) < 2:
        return (main_shapes[0], None) if main_shapes else (None, None)
    return main_shapes[0], main_shapes[1]


def remove_tagged_shapes(slide):
    for sh in list(slide.shapes):
        if sh.name.startswith(TAG_CUSTOM_PREFIX):
            sh._element.getparent().remove(sh._element)


def normalize_footer_and_number(slide, slide_num: int):
    """Chuẩn hóa duy nhất 1 kiểu chân trang (w=9,5 in) và 1 vị trí số trang góc phải."""
    for sh in list(slide.shapes):
        if not sh.has_text_frame:
            continue
        if sh.top >= Inches(6.8):
            txt = sh.text_frame.text.strip()
            is_old_footer = "Công nghệ Thông tin" in txt or "Nhóm 11" in txt
            is_old_num = (sh.width < Inches(0.85)) and (txt.isdigit() or txt in ("‹#›", ""))
            if is_old_footer or is_old_num or sh.name in (TAG_FOOTER, TAG_SLIDENUM):
                sh._element.getparent().remove(sh._element)

    if slide_num == 1:
        # Trang bìa giữ tên trường gọn ở chân trang, không hiện số trang 1
        tb = slide.shapes.add_textbox(Inches(0.85), Inches(7.06), Inches(11.65), Inches(0.28))
        tb.name = TAG_FOOTER
        tf = tb.text_frame
        tf.word_wrap = True
        p = tf.paragraphs[0]
        p.alignment = PP_ALIGN.CENTER
        r = p.add_run()
        r.text = "Trường Đại học Công nghệ Thông tin, ĐHQG-HCM"
        r.font.name = "Arial"
        r.font.size = Pt(10)
        r.font.color.rgb = C_MUTED
        return

    # Đường kẻ chân trang mảnh cho slide nội dung (2..26)
    line = slide.shapes.add_shape(MSO_SHAPE.RECTANGLE, Inches(0.85), Inches(7.00), Inches(11.65), Inches(0.012))
    line.name = f"{TAG_FOOTER}_LINE"
    line.fill.solid()
    line.fill.fore_color.rgb = C_LINE
    line.line.fill.background()

    tb = slide.shapes.add_textbox(Inches(0.85), Inches(7.06), Inches(9.80), Inches(0.28))
    tb.name = TAG_FOOTER
    tf = tb.text_frame
    tf.word_wrap = True
    tf.margin_left = tf.margin_top = tf.margin_bottom = 0
    p = tf.paragraphs[0]
    r = p.add_run()
    r.text = FOOTER_TEXT
    r.font.name = "Arial"
    r.font.size = Pt(10)
    r.font.color.rgb = C_MUTED

    if slide_num != 26:
        nb = slide.shapes.add_textbox(Inches(11.95), Inches(7.06), Inches(0.55), Inches(0.28))
        nb.name = TAG_SLIDENUM
        tf = nb.text_frame
        tf.margin_left = tf.margin_right = tf.margin_top = tf.margin_bottom = 0
        p = tf.paragraphs[0]
        p.alignment = PP_ALIGN.RIGHT
        r = p.add_run()
        r.text = str(slide_num)
        r.font.name = "Arial"
        r.font.size = Pt(10)
        r.font.bold = True
        r.font.color.rgb = C_NAVY


def keep_presentation_slides(prs, selected_slides=KEEP_SLIDES):
    for original_num in range(len(prs.slides), 0, -1):
        if original_num in selected_slides:
            continue
        slide_id = prs.slides._sldIdLst[original_num - 1]
        relationship_id = slide_id.rId
        prs.slides._sldIdLst.remove(slide_id)
        prs.part.drop_rel(relationship_id)

    for slide_num, slide in enumerate(prs.slides, 1):
        for shape in slide.shapes:
            if not shape.has_text_frame:
                continue
            text = shape.text_frame.text.strip()
            if shape.name == TAG_SLIDENUM or text == "‹#›":
                shape.text_frame.text = str(slide_num)


def set_title_text(title_sh, title_text: str, font_pt: float = 24.0):
    title_sh.left, title_sh.top, title_sh.width, title_sh.height = (
        Inches(0.85), Inches(0.22), Inches(11.65), Inches(0.72)
    )
    tf = title_sh.text_frame
    tf.word_wrap = True
    p = tf.paragraphs[0]
    if p.runs:
        p.runs[0].text = title_text
        p.runs[0].font.name = "Arial"
        p.runs[0].font.size = Pt(font_pt)
        p.runs[0].font.bold = True
        p.runs[0].font.color.rgb = C_NAVY
        for r in p.runs[1:]:
            r.text = ""
    else:
        r = p.add_run()
        r.text = title_text
        r.font.name = "Arial"
        r.font.size = Pt(font_pt)
        r.font.bold = True
        r.font.color.rgb = C_NAVY
    for extra_p in tf.paragraphs[1:]:
        for r in extra_p.runs:
            r.text = ""


def remove_body_shape(body_sh):
    if body_sh is not None:
        body_sh._element.getparent().remove(body_sh._element)


def add_rule(slide, left_in: float, top_in: float, width_in: float, height_in: float, tag: str, color: RGBColor = C_LINE):
    bar = slide.shapes.add_shape(MSO_SHAPE.RECTANGLE, Inches(left_in), Inches(top_in), Inches(width_in), Inches(height_in))
    bar.name = tag
    bar.fill.solid()
    bar.fill.fore_color.rgb = color
    bar.line.fill.background()
    bar.shadow.inherit = False
    return bar


def set_clean_bullets(
    body_shape,
    bullets: list[str],
    font_pt: float = 14.0,
    space_after_pt: float = 7.0,
    line_spacing: float = 1.15,
    bullet_char: str = "",
):
    """Danh sách gạch đầu dòng học thuật tự nhiên (placeholder UIT đã có sẵn dấu bullet)."""
    tf = body_shape.text_frame
    tf.clear()
    tf.word_wrap = True
    for i, text in enumerate(bullets):
        p = tf.paragraphs[0] if i == 0 else tf.add_paragraph()
        p.alignment = PP_ALIGN.LEFT
        p.space_after = Pt(space_after_pt)
        p.line_spacing = line_spacing
        r = p.add_run()
        r.text = f"{bullet_char}{text}" if bullet_char and not text.startswith(("•", "-", "1.", "2.", "3.", "4.", "5.")) else text
        r.font.name = "Arial"
        r.font.bold = False
        r.font.size = Pt(font_pt)
        r.font.color.rgb = C_DARK


def add_textbox(
    slide,
    left_in: float,
    top_in: float,
    width_in: float,
    height_in: float,
    text: str,
    *,
    tag: str,
    font_pt: float = 12.5,
    bold: bool = False,
    italic: bool = False,
    color: RGBColor = C_DARK,
    align=PP_ALIGN.LEFT,
    line_spacing: float = 1.14,
):
    tb = slide.shapes.add_textbox(Inches(left_in), Inches(top_in), Inches(width_in), Inches(height_in))
    tb.name = tag
    tf = tb.text_frame
    tf.word_wrap = True
    tf.margin_left = tf.margin_right = Pt(2)
    tf.margin_top = tf.margin_bottom = Pt(1)
    for i, line in enumerate(text.split("\n")):
        p = tf.paragraphs[0] if i == 0 else tf.add_paragraph()
        p.alignment = align
        p.line_spacing = line_spacing
        r = p.add_run()
        r.text = line
        r.font.name = "Arial"
        r.font.size = Pt(font_pt)
        r.font.bold = bold
        r.font.italic = italic
        r.font.color.rgb = color
    return tb


def add_kpi_column(
    slide,
    left_in: float,
    top_in: float,
    width_in: float,
    *,
    tag: str,
    metric: str,
    label: str,
    detail: str,
    accent: RGBColor = C_NAVY,
):
    """Chỉ số nổi bật tối giản: vạch kẻ mảnh phía trên + số lớn trên nền trắng."""
    add_rule(slide, left_in, top_in, width_in, 0.04, f"{tag}_RULE", accent)
    add_textbox(
        slide, left_in, top_in + 0.10, width_in, 0.52, metric,
        tag=f"{tag}_VAL", font_pt=24.0, bold=True, color=accent,
    )
    add_textbox(
        slide, left_in, top_in + 0.64, width_in, 0.32, label,
        tag=f"{tag}_LBL", font_pt=13.5, bold=True, color=C_DARK,
    )
    add_textbox(
        slide, left_in, top_in + 0.98, width_in, 0.62, detail,
        tag=f"{tag}_DTL", font_pt=12.5, color=C_MUTED,
    )


def add_section_column(
    slide,
    left_in: float,
    top_in: float,
    width_in: float,
    height_in: float,
    *,
    tag: str,
    heading: str,
    lines: list[str],
    accent: RGBColor = C_NAVY,
    heading_pt: float = 14.0,
    body_pt: float = 13.0,
    space_after_pt: float = 5.5,
):
    """Cột nội dung tối giản không khung màu pastel: vạch mảnh + tiêu đề + gạch đầu dòng."""
    add_rule(slide, left_in, top_in, width_in, 0.035, f"{tag}_RULE", accent)
    add_textbox(
        slide, left_in, top_in + 0.09, width_in, 0.36, heading,
        tag=f"{tag}_HDR", font_pt=heading_pt, bold=True, color=accent,
    )
    tb = slide.shapes.add_textbox(
        Inches(left_in), Inches(top_in + 0.48), Inches(width_in), Inches(max(0.4, height_in - 0.48))
    )
    tb.name = f"{tag}_TXT"
    set_clean_bullets(tb, lines, font_pt=body_pt, space_after_pt=space_after_pt, line_spacing=1.14, bullet_char="• ")


def add_formula_strip(
    slide,
    left_in: float,
    top_in: float,
    width_in: float,
    height_in: float,
    *,
    tag: str,
    title: str,
    body: str,
    accent: RGBColor = C_NAVY,
    font_pt: float = 13.0,
):
    """Khối công thức học thuật: nền xám siêu nhạt + thanh dọc mỏng bên trái, không bo góc pastel."""
    bg = slide.shapes.add_shape(MSO_SHAPE.RECTANGLE, Inches(left_in), Inches(top_in), Inches(width_in), Inches(height_in))
    bg.name = f"{tag}_BG"
    bg.fill.solid()
    bg.fill.fore_color.rgb = C_SOFT
    bg.line.color.rgb = C_LINE
    bg.line.width = Pt(0.75)
    bg.shadow.inherit = False

    add_rule(slide, left_in, top_in, 0.07, height_in, f"{tag}_BAR", accent)

    tb = slide.shapes.add_textbox(
        Inches(left_in + 0.18), Inches(top_in + 0.06), Inches(width_in - 0.28), Inches(height_in - 0.12)
    )
    tb.name = f"{tag}_TXT"
    tf = tb.text_frame
    tf.word_wrap = True
    tf.vertical_anchor = MSO_ANCHOR.MIDDLE
    tf.margin_left = tf.margin_right = tf.margin_top = tf.margin_bottom = Pt(1)

    p0 = tf.paragraphs[0]
    p0.line_spacing = 1.15
    if title:
        r0 = p0.add_run()
        r0.text = title + "  "
        r0.font.name = "Arial"
        r0.font.size = Pt(font_pt)
        r0.font.bold = True
        r0.font.color.rgb = accent

    lines = body.split("\n")
    r1 = p0.add_run()
    r1.text = lines[0]
    r1.font.name = "Arial"
    r1.font.size = Pt(font_pt)
    r1.font.bold = False
    r1.font.color.rgb = C_DARK

    for extra in lines[1:]:
        p = tf.add_paragraph()
        p.space_before = Pt(3)
        p.line_spacing = 1.14
        r = p.add_run()
        r.text = extra
        r.font.name = "Arial"
        r.font.size = Pt(max(11.5, font_pt - 0.8))
        r.font.color.rgb = C_SLATE


def _load_image_stream(fig_path: Path, crop_frac: tuple[float, float, float, float] | None = None):
    if not fig_path.is_file():
        raise FileNotFoundError(f"Thiếu hình minh họa: {fig_path}")
    with Image.open(fig_path) as im:
        if crop_frac is not None:
            w, h = im.size
            l, t, r, b = crop_frac
            im = im.crop((int(w * l), int(h * t), int(w * r), int(h * b)))
        w_px, h_px = im.size
        buf = BytesIO()
        im.save(buf, format="PNG")
        buf.seek(0)
        return buf, w_px, h_px


def add_fitted_figure(
    slide,
    fig_path: Path,
    left_in: float,
    top_in: float,
    max_w_in: float,
    max_h_in: float,
    *,
    tag: str,
    crop_frac: tuple[float, float, float, float] | None = None,
    center_in_box: bool = True,
    add_border: bool = False,
    caption: str | None = None,
):
    cap_h = 0.28 if caption else 0.0
    avail_h = max(0.4, max_h_in - cap_h)
    buf, w_px, h_px = _load_image_stream(fig_path, crop_frac=crop_frac)
    ratio = w_px / h_px
    width_in = max_w_in
    height_in = width_in / ratio
    if height_in > avail_h:
        height_in = avail_h
        width_in = height_in * ratio

    px_left = left_in + (max_w_in - width_in) / 2.0 if center_in_box else left_in
    px_top = top_in + (avail_h - height_in) / 2.0 if center_in_box else top_in
    pic = slide.shapes.add_picture(
        buf, Inches(px_left), Inches(px_top), width=Inches(width_in), height=Inches(height_in)
    )
    pic.name = tag
    if add_border:
        pic.line.color.rgb = C_LINE
        pic.line.width = Pt(0.9)
    if caption:
        add_textbox(
            slide, left_in, px_top + height_in + 0.04, max_w_in, 0.24, caption,
            tag=f"{tag}_CAP", font_pt=10.2, italic=True, color=C_MUTED, align=PP_ALIGN.CENTER,
        )
    return pic


def add_styled_table(
    slide,
    headers: list[str],
    rows: list[list[str]],
    col_widths: list[float],
    *,
    left_in: float,
    top_in: float,
    height_in: float,
    tag: str,
    header_pt: float = 12.0,
    font_pt: float = 11.2,
    note: str | None = None,
    note_top_in: float | None = None,
    title: str | None = None,
):
    if title:
        add_textbox(
            slide, left_in, top_in - 0.30, sum(col_widths), 0.26, title,
            tag=f"{tag}_TCAP", font_pt=11.5, bold=True, color=C_NAVY, align=PP_ALIGN.LEFT,
        )

    total_w = sum(col_widths)
    tbl_shape = slide.shapes.add_table(
        len(rows) + 1, len(headers), Inches(left_in), Inches(top_in), Inches(total_w), Inches(height_in)
    )
    tbl_shape.name = tag
    tbl = tbl_shape.table
    for ci, w_in in enumerate(col_widths):
        tbl.columns[ci].width = Inches(w_in)

    for ci, text in enumerate(headers):
        cell = tbl.cell(0, ci)
        cell.vertical_anchor = MSO_ANCHOR.MIDDLE
        cell.margin_left = cell.margin_right = Pt(5)
        cell.margin_top = cell.margin_bottom = Pt(3)
        cell.fill.solid()
        cell.fill.fore_color.rgb = C_NAVY
        p = cell.text_frame.paragraphs[0]
        p.alignment = PP_ALIGN.CENTER if ci > 0 else PP_ALIGN.LEFT
        r = p.add_run()
        r.text = text
        r.font.name = "Arial"
        r.font.size = Pt(header_pt)
        r.font.bold = True
        r.font.color.rgb = C_WHITE

    for ri, row_vals in enumerate(rows, 1):
        bg = C_ROW_ALT if ri % 2 == 1 else C_WHITE
        for ci, val in enumerate(row_vals):
            cell = tbl.cell(ri, ci)
            cell.vertical_anchor = MSO_ANCHOR.MIDDLE
            cell.margin_left = cell.margin_right = Pt(5)
            cell.margin_top = cell.margin_bottom = Pt(3)
            cell.fill.solid()
            cell.fill.fore_color.rgb = bg
            p = cell.text_frame.paragraphs[0]
            p.alignment = PP_ALIGN.CENTER if (ci > 0 and len(val) <= 22) else PP_ALIGN.LEFT
            p.line_spacing = 1.06
            r = p.add_run()
            r.text = val
            r.font.name = "Arial"
            r.font.size = Pt(font_pt)
            r.font.bold = (ci == 0)
            r.font.color.rgb = C_NAVY if ci == 0 else C_DARK

    if note:
        nt = note_top_in if note_top_in is not None else (top_in + height_in + 0.08)
        add_textbox(
            slide, left_in, nt, total_w, 0.36, note,
            tag=f"{tag}_NOTE", font_pt=10.5, italic=True, color=C_MUTED,
        )


def add_two_col_refs(slide, body_sh, cols: tuple[list, list]):
    remove_body_shape(body_sh)
    for col_idx, (items, left_in) in enumerate(((cols[0], 0.85), (cols[1], 6.80)), 1):
        tb = slide.shapes.add_textbox(Inches(left_in), Inches(1.08), Inches(5.68), Inches(5.78))
        tb.name = f"N11_REF_COL{col_idx}"
        tf = tb.text_frame
        tf.word_wrap = True
        for i, (tag, body) in enumerate(items):
            p = tf.paragraphs[0] if i == 0 else tf.add_paragraph()
            p.space_after = Pt(3.6)
            p.line_spacing = 1.08
            r1 = p.add_run()
            r1.text = tag
            r1.font.name = "Arial"
            r1.font.bold = True
            r1.font.size = Pt(10.2)
            r1.font.color.rgb = C_NAVY
            r2 = p.add_run()
            r2.text = body
            r2.font.name = "Arial"
            r2.font.bold = False
            r2.font.size = Pt(10.2)
            r2.font.color.rgb = C_DARK


def build_slide_content(slide_num: int, slide):
    title_sh, body_sh = find_title_and_body(slide)

    if slide_num == 1:
        for sh in slide.shapes:
            if sh.has_text_frame and "GVHD:" in sh.text_frame.text:
                sh.top = Inches(4.30)
                sh.left = Inches(1.40)
                sh.width = Inches(10.50)
                for p in sh.text_frame.paragraphs:
                    p.alignment = PP_ALIGN.CENTER
        return

    if slide_num == 2:
        if title_sh is not None:
            remove_body_shape(title_sh)
        # Nền slide 2 của mẫu UIT đã có sẵn tiêu đề "NỘI DUNG" và họa tiết mạch hai bên;
        # đặt 4 mục gọn trong vùng trắng trung tâm (x = 3.15..10.20) để không đè lên nền mẫu.
        toc_items = [
            ("01", "Mở đầu, bài toán 5V và kiến trúc hệ thống", "Bối cảnh, mục tiêu, phạm vi, khảo sát nghiên cứu liên quan và kiến trúc pipeline"),
            ("02", "Cơ sở lý thuyết và phương pháp triển khai", "Parquet, Apache Spark, làm sạch GIGO, hồi quy OLS, đồ thị và KNN/LSH/FAISS"),
            ("03", "Kết quả thực nghiệm và Web Dashboard", "Đánh giá 4 kịch bản trên METR-LA, PEMS-BAY, Ngã tư Hàng Xanh và giao diện trực quan"),
            ("04", "Kết luận, hạn chế và hướng phát triển", "Đối chiếu 5 mục tiêu, phân tích giới hạn hiện tại, hướng mở rộng và tài liệu tham khảo"),
        ]
        for idx, (num, heading, desc) in enumerate(toc_items):
            y = 1.82 + idx * 1.18
            add_textbox(
                slide, 3.10, y, 0.72, 0.50, num,
                tag=f"N11_TOC_N{idx+1}", font_pt=21.0, bold=True, color=C_TEAL if idx % 2 else C_NAVY,
            )
            add_textbox(
                slide, 3.88, y + 0.02, 6.25, 0.34, heading,
                tag=f"N11_TOC_H{idx+1}", font_pt=15.0, bold=True, color=C_NAVY,
            )
            add_textbox(
                slide, 3.88, y + 0.38, 6.25, 0.44, desc,
                tag=f"N11_TOC_D{idx+1}", font_pt=11.8, color=C_MUTED,
            )
            if idx < 3:
                add_rule(slide, 3.10, y + 0.96, 7.05, 0.012, f"N11_TOC_L{idx+1}", C_LINE)
        return

    if slide_num == 26:
        add_textbox(
            slide, 1.15, 6.12, 11.00, 0.42,
            "Nhóm 11: Trần Hoàng Hôn, Nguyễn Duy Khang, Phạm Thành Trung, Vũ Văn Duy  |  GVHD: TS. Hà Minh Tân",
            tag="N11_QA_SUB", font_pt=12.5, bold=True, color=C_NAVY, align=PP_ALIGN.CENTER,
        )
        return

    if title_sh is None:
        raise RuntimeError(f"Không tìm thấy tiêu đề trên Slide {slide_num}")

    if slide_num == 3:
        set_title_text(title_sh, "Mở đầu và lý do chọn đề tài")
        add_kpi_column(
            slide, 0.85, 1.18, 3.60,
            tag="N11_S03_K1", metric="8,11%",
            label="Nhiễu mất tín hiệu METR-LA",
            detail="575.302 / 7,09M ô bằng 0.0, có thể làm sai khoảng cách giữa các chuỗi vận tốc.",
            accent=C_ACCENT_WARN,
        )
        add_kpi_column(
            slide, 4.88, 1.18, 3.60,
            tag="N11_S03_K2", metric="16,94M dòng",
            label="Ngưỡng RAM trên PEMS-BAY",
            detail="Rolling 60 phút: Pandas chạm giới hạn đặt trước 3.200 MiB. PySpark hoàn tất trong 4,180 s.",
            accent=C_NAVY,
        )
        add_kpi_column(
            slide, 8.90, 1.18, 3.60,
            tag="N11_S03_K3", metric="0,516 ms",
            label="Truy hồi nhanh gấp 158×",
            detail="PEMS-BAY, 16,92M vector: trung vị độ trễ trung bình qua 3 lượt đo HNSW.",
            accent=C_TEAL,
        )
        body_sh.left, body_sh.top, body_sh.width, body_sh.height = (Inches(0.85), Inches(3.25), Inches(11.65), Inches(3.35))
        set_clean_bullets(
            body_sh,
            [
                "Mạng cảm biến giao thông ghi nhận vận tốc mỗi 5 phút, phát sinh hàng chục triệu bản ghi trên đồ thị đô thị.",
                "Đầu vào truy vấn là 12 mốc vận tốc liên tiếp trên lưới 5 phút. Đầu ra là 10 cửa sổ lịch sử tương đồng theo khoảng cách Euclid.",
                "METR-LA và PEMS-BAY dùng cho thực nghiệm. Hàng Xanh là nghiên cứu tình huống GIS độc lập.",
            ],
            font_pt=15.5,
            space_after_pt=12.0,
        )

    elif slide_num == 4:
        set_title_text(title_sh, "Mục tiêu và phạm vi thực hiện")
        remove_body_shape(body_sh)
        goals = [
            ("1.", "Xây dựng pipeline lưu trữ Parquet nén Snappy (phân vùng year_month, TIMESTAMP_NTZ) và xử lý phân tán bằng PySpark 3.5, giảm 3,22×–7,11× dung lượng đĩa."),
            ("2.", "Kiểm toán 24,03 triệu ô và làm sạch GIGO bằng nội suy tối đa 3 bước. Giữ nhãn thời gian gốc và tốc độ thấp hợp lệ."),
            ("3.", "Đo cô lập thời gian thực thi và đỉnh RAM giữa Pandas và PySpark từ 1M đến 16,94M dòng PEMS-BAY nhằm xác định điểm đảo chiều quy mô."),
            ("4.", "Đối chứng Exact KNN, Spark BRP-LSH và FAISS (HNSW, IVF-Flat, IVF-PQ) trên Recall@10, độ trễ truy vấn, tỷ lệ ứng viên và dung lượng chỉ mục."),
            ("5.", "Trích xuất đồ thị có hướng Ngã tư Hàng Xanh (20 nút, 37 cung), tích hợp 90 ngày mưa Open-Meteo lên Web Dashboard Streamlit và Folium 4 trang."),
        ]
        for idx, (num, text) in enumerate(goals):
            y = 1.15 + idx * 0.84
            add_textbox(slide, 0.85, y, 0.45, 0.50, num, tag=f"N11_S04_N{idx+1}", font_pt=15.0, bold=True, color=C_NAVY)
            add_textbox(slide, 1.32, y, 11.18, 0.72, text, tag=f"N11_S04_G{idx+1}", font_pt=13.8, color=C_DARK)

        add_formula_strip(
            slide, 0.85, 5.55, 11.65, 1.12,
            tag="N11_S04_SCOPE",
            title="Phạm vi đề tài:",
            body="Tập trung vào hạ tầng dữ liệu lớn (Spark/Parquet), làm sạch GIGO và tìm kiếm tương đồng (LSH/ANN); không huấn luyện mô hình học sâu dự báo lưu lượng (ST-GNN/LSTM). Tập Parquet sạch và ma trận trọng số Gaussian W là đầu vào sẵn sàng cho nghiên cứu dự báo mở rộng.",
            accent=C_ACCENT_WARN,
            font_pt=12.8,
        )

    elif slide_num == 5:
        set_title_text(title_sh, "Đặc trưng 5V Big Data của bài toán")
        remove_body_shape(body_sh)
        spec = SLIDE_5_TABLE
        add_styled_table(
            slide, spec["headers"], spec["rows"], spec["col_widths"],
            left_in=0.85, top_in=spec["top_in"], height_in=spec["height_in"],
            tag="N11_TBL_S05", header_pt=spec["header_pt"], font_pt=spec["font_pt"],
        )

    elif slide_num == 6:
        set_title_text(title_sh, "Khảo sát nghiên cứu và công nghệ liên quan")
        remove_body_shape(body_sh)
        spec = SLIDE_6_TABLE
        add_styled_table(
            slide, spec["headers"], spec["rows"], spec["col_widths"],
            left_in=0.85, top_in=spec["top_in"], height_in=spec["height_in"],
            tag="N11_TBL_S06", header_pt=spec["header_pt"], font_pt=spec["font_pt"],
            note=spec["note"],
            title="Bảng 1: So sánh các công trình và công nghệ liên quan",
        )

    elif slide_num == 7:
        set_title_text(title_sh, "Khoảng trống nghiên cứu và kiến trúc hệ thống")
        body_sh.left, body_sh.top, body_sh.width, body_sh.height = (Inches(0.85), Inches(1.00), Inches(11.65), Inches(1.55))
        set_clean_bullets(
            body_sh,
            [
                "Chuẩn hóa Parquet, kiểm toán GIGO và đo tài nguyên Pandas/PySpark trên máy thử nghiệm.",
                "Tìm kiếm tương đồng: so sánh hệ thống Exact KNN, Spark BRP-LSH và FAISS (HNSW, IVF-Flat, IVF-PQ) trên chuỗi vận tốc 12D và 24D.",
                "Ứng dụng TP.HCM: dựng đồ thị có hướng Hàng Xanh (20 nút, 37 cung) kèm lớp thời tiết Open-Meteo lên Web Dashboard 4 trang.",
            ],
            font_pt=13.2,
            space_after_pt=4.5,
        )
        add_fitted_figure(
            slide, FIG_1_1, 0.85, 2.65, 11.65, 4.18,
            tag="N11_FIG_S07",
            caption="Hình 1: Kiến trúc pipeline 3 tầng tách độc lập nhánh đánh giá California (3A) và nhánh GIS TP.HCM (3B).",
        )

    elif slide_num == 8:
        set_title_text(title_sh, "Kiến trúc lưu trữ Parquet và Apache Spark")
        add_section_column(
            slide, 0.85, 1.15, 3.60, 2.35,
            tag="N11_S08_C1", heading="1. Lưu trữ cột Parquet",
            lines=["Nén Snappy, phân vùng year_month", "Lược đồ 6 cột (TIMESTAMP_NTZ)", "Column & Partition Pruning", "Giảm 7,11× (LA) và 3,22× (BAY)"],
            accent=C_NAVY, heading_pt=13.5, body_pt=12.5, space_after_pt=4.0,
        )
        add_section_column(
            slide, 4.88, 1.15, 3.60, 2.35,
            tag="N11_S08_C2", heading="2. Spark SQL, Catalyst & AQE",
            lines=["Thực thi lười theo đồ thị DAG", "48 shuffle partitions (8 × 6 lõi)", "AQE gộp phân hoạch, mục tiêu 16 MiB", "KryoSerializer cho tuần tự hóa"],
            accent=C_SLATE, heading_pt=13.5, body_pt=12.5, space_after_pt=4.0,
        )
        add_section_column(
            slide, 8.90, 1.15, 3.60, 2.35,
            tag="N11_S08_C3", heading="3. Tungsten & PyArrow",
            lines=["UnsafeRow + Whole-Stage CodeGen", "Tắt fallback pickle để bắt lỗi sớm", "Xuất vector qua Parquet tạm", "Tránh tràn heap JVM trên 16,92M vec"],
            accent=C_TEAL, heading_pt=13.5, body_pt=12.5, space_after_pt=4.0,
        )
        add_rule(slide, 0.85, 3.65, 11.65, 0.015, "N11_S08_DIV", C_LINE)
        body_sh.left, body_sh.top, body_sh.width, body_sh.height = (Inches(0.85), Inches(3.82), Inches(11.65), Inches(2.90))
        set_clean_bullets(
            body_sh,
            [
                "Sắp xếp theo (timestamp, sensor_id) giúp cột timestamp lặp 207–325 lần liên tiếp, nén METR-LA xuống 9,8 MiB (đảo khóa tăng lên 20,9 MiB).",
                "Tinh chỉnh 48 partitions trên 16,94M dòng giảm 25% thời gian export (47,75 s → 36,00 s) và 34% RAM đỉnh (5.273 → 3.504 MiB) so với cấu hình 8 partitions.",
                "Ghi 12 cột float32 ra Parquet trung gian rồi đọc bằng PyArrow hạ đỉnh RAM METR-LA từ 6.265 xuống 3.422 MiB và xuất trọn 16,92M vector với driver 2g.",
            ],
            font_pt=14.0,
            space_after_pt=8.0,
        )

    elif slide_num == 9:
        set_title_text(title_sh, "Nguyên lý GIGO và nội suy tuyến tính có chặn")
        remove_body_shape(body_sh)

        # 4 bước xử lý dạng dải ngang tối giản
        steps = [
            ("1. Chuẩn lưới", "Giữ nhãn TIMESTAMP_NTZ mỗi 5 phút, không tự sinh mốc mới."),
            ("2. Gắn nhãn thiếu", "Đánh dấu speed = 0.0, null/NaN hoặc ngoài khoảng (0, 80] mph."),
            ("3. Nội suy có chặn", "Quét 2 mốc neo tₐ, t_b thỏa t_b − tₐ ≤ 20 phút (tối đa 3 bước)."),
            ("4. Lọc và kiểm tra", "Loại dòng chưa khôi phục, xác nhận 0 lỗi tốc độ, xuất Parquet."),
        ]
        for idx, (h, d) in enumerate(steps):
            x = 0.85 + idx * 2.98
            add_rule(slide, x, 1.12, 2.72, 0.035, f"N11_S09_R{idx+1}", C_NAVY if idx < 3 else C_TEAL)
            add_textbox(slide, x, 1.20, 2.72, 0.30, h, tag=f"N11_S09_H{idx+1}", font_pt=13.0, bold=True, color=C_NAVY)
            add_textbox(slide, x, 1.54, 2.72, 0.96, d, tag=f"N11_S09_D{idx+1}", font_pt=12.0, color=C_DARK)

        add_formula_strip(
            slide, 0.85, 2.68, 11.65, 0.82,
            tag="N11_S09_EQ",
            title="Công thức nội suy:",
            body="ŝᵢ(t) = sᵢ(tₐ) + [(t − tₐ) / (t_b − tₐ)] · (sᵢ(t_b) − sᵢ(tₐ))    khi  (t_b − tₐ)/Δ − 1 ≤ M_max = 3  (Δ = 5 phút)\nLưu ý: Phép nội suy hai đầu dùng cả mốc sau t_b (phi nhân quả), áp dụng cho tiền xử lý dữ liệu lịch sử theo lô.",
            accent=C_NAVY,
            font_pt=12.6,
        )

        add_section_column(
            slide, 0.85, 3.76, 5.55, 2.90,
            tag="N11_S09_OK", heading="Trường hợp được nội suy (khuyết ≤ 15 phút)",
            lines=[
                "Có đủ 2 mốc neo hợp lệ tₐ và t_b cách nhau tối đa 20 phút.",
                "Khôi phục 24.254 điểm trên METR-LA và 868 điểm trên PEMS-BAY (521 ô 0.0 + 347 điểm > 80 mph).",
                "Phục hồi ròng +150.886 cửa sổ 12 bước (METR-LA) và +5.006 cửa sổ (PEMS-BAY).",
            ],
            accent=C_TEAL, heading_pt=13.5, body_pt=12.8, space_after_pt=6.0,
        )
        add_section_column(
            slide, 6.95, 3.76, 5.55, 2.90,
            tag="N11_S09_DROP", heading="Trường hợp loại bỏ (khuyết > 15 phút / biên / DST)",
            lines=[
                "Không bắc cầu qua chuỗi mất tín hiệu dài, đầu–cuối chuỗi hay bước nhảy DST 65 phút (12/03/2017).",
                "Loại 551.048 dòng METR-LA và 521 dòng PEMS-BAY; không dùng điền trung vị hay forward/backward fill.",
                "IQR chỉ đánh dấu ứng viên. Tốc độ thấp hợp lệ được giữ vì có thể phản ánh ùn tắc. Cửa sổ 12 mốc phải trải đúng 55 phút.",
            ],
            accent=C_ACCENT_WARN, heading_pt=13.5, body_pt=12.8, space_after_pt=6.0,
        )

    elif slide_num == 10:
        set_title_text(title_sh, "Hồi quy OLS và điều kiện đồng bộ không–thời gian")
        remove_body_shape(body_sh)

        add_formula_strip(
            slide, 0.85, 1.12, 11.65, 1.05,
            tag="N11_S10_EQ",
            title="Hồi quy OLS cho nghiên cứu mở rộng",
            body="y = Xβ + ε   ⇒   β̂ = (XᵀX)⁻¹ Xᵀy,    R² = 1 − ∑(yᵢ − ŷᵢ)² / ∑(yᵢ − ȳ)²\ny: vận tốc lưu thông; X: lượng mưa (mm/h), độ ẩm (%), gió (km/h), biến giả giờ cao điểm; β̂: hệ số liên hệ ước lượng (khi X có hạng cột đầy đủ).",
            accent=C_NAVY,
            font_pt=13.0,
        )

        conds = [
            ("1. Cùng không gian", "Trạm thời tiết và cảm biến vận tốc nằm trên cùng hành lang giao thông."),
            ("2. Cùng kỳ quan sát", "Trùng khớp chính xác khung ngày, tháng, năm thu thập dữ liệu."),
            ("3. Đồng bộ múi giờ", "Đưa hai chuỗi cùng địa bàn về cùng múi giờ và kiểm tra khoảng hở DST nếu có."),
            ("4. Cùng tần suất", "Tổng hợp chuỗi tốc độ 5 phút sang lưới 1 giờ khớp chuẩn Open-Meteo."),
        ]
        for idx, (h, d) in enumerate(conds):
            x = 0.85 + idx * 2.98
            add_rule(slide, x, 2.45, 2.72, 0.035, f"N11_S10_R{idx+1}", C_SLATE)
            add_textbox(slide, x, 2.55, 2.72, 0.32, h, tag=f"N11_S10_H{idx+1}", font_pt=13.0, bold=True, color=C_NAVY)
            add_textbox(slide, x, 2.92, 2.72, 1.25, d, tag=f"N11_S10_D{idx+1}", font_pt=12.5, color=C_DARK)

        add_formula_strip(
            slide, 0.85, 4.48, 11.65, 2.10,
            tag="N11_S10_BOUNDARY",
            title="Nguyên tắc tách dữ liệu giữa Mỹ và TP.HCM:",
            body="\n• Dữ liệu Mỹ: METR-LA (Los Angeles, 03–06/2012) và PEMS-BAY (San Francisco Bay, 01–06/2017, TIMESTAMP_NTZ).\n• Dữ liệu TP.HCM: Đồ thị Hàng Xanh (OSMnx) và khí tượng Open-Meteo (16/08–13/11/2026, UTC+7).\n• Không ghép chéo thời tiết TP.HCM với tốc độ Mỹ để chạy OLS vì vi phạm điều kiện 1 và 2; Open-Meteo là lớp bối cảnh GIS cho đến khi có dữ liệu vận tốc thực địa cùng kỳ tại Hàng Xanh.",
            accent=C_ACCENT_WARN,
            font_pt=12.8,
        )

    elif slide_num == 11:
        set_title_text(title_sh, "Đồ thị không–thời gian và vector +graph 24D")
        body_sh.left, body_sh.top, body_sh.width, body_sh.height = (Inches(0.85), Inches(1.00), Inches(11.65), Inches(2.08))
        set_clean_bullets(
            body_sh,
            [
                "Đồ thị có hướng G = (V, E, W) trên UTM 48N: 20 nút, 37 cung gồm 14 cặp cung ngược chiều và 9 cung một chiều, tổng dài 12.706,71 m.",
                "Ma trận trọng số Gaussian [1]: Wᵢⱼ = exp(−dist_Dijkstra(vᵢ, vⱼ)² / σ²) với σ = 626,83 m, ngưỡng trọng số ε = 0,1 → 135/400 ô khác 0 (33,8%).",
                "Benchmark +graph 24D dùng đồ thị cảm biến riêng của METR-LA/PEMS-BAY: ghép 12 vận tốc của cảm biến với 12 vận tốc trung bình có trọng số của lân cận. Hình 2 minh họa đồ thị Hàng Xanh.",
            ],
            font_pt=12.6,
            space_after_pt=4.5,
        )
        add_fitted_figure(
            slide, FIG_2_1, 0.85, 3.14, 11.65, 3.72,
            tag="N11_FIG_S11",
            caption="Hình 2: Đồ thị có hướng cụm Ngã tư Hàng Xanh (20 nút, 37 cung) và ma trận trọng số Gaussian W bất đối xứng.",
        )

    elif slide_num == 12:
        set_title_text(title_sh, "Tìm kiếm vét cạn Exact KNN và lỗi float32")
        remove_body_shape(body_sh)

        add_formula_strip(
            slide, 0.85, 1.10, 11.65, 1.25,
            tag="N11_S12_VEC",
            title="Vector cửa sổ trượt 12D:",
            body="xᵢ,ₜ = (sᵢ(t − 11Δ), ..., sᵢ(t)) ∈ R¹²  (w = 12 bước × Δ = 5 phút, bắt buộc span = 55 phút; dùng Euclid ||x − q||₂ để phân biệt mức vận tốc 20 vs. 65 mph).\nExact KNN tốn O(N·d + N log k) cho 1 truy vấn (tăng tuyến tính lên 81,67 ms ở N = 16,92M) và O(N²·d) khi đối chiếu toàn cặp.",
            accent=C_NAVY,
            font_pt=12.6,
        )

        add_section_column(
            slide, 0.85, 2.65, 5.55, 4.05,
            tag="N11_S12_BUG", heading="Vấn đề: Triệt tiêu số học float32 (IndexFlatL2)",
            lines=[
                "FAISS IndexFlatL2 khai triển ||x − q||² = ||x||² + ||q||² − 2xᵀq trong chuẩn float32.",
                "Với vận tốc ~58 mph trên 12 chiều: ||x||² ≈ 4×10⁴ ⇒ sai số bình phương ≈ u_fp32 · ||x||² ≈ 2,4×10⁻³ mph² (u_fp32 = 2⁻²⁴).",
                "Sai số khoảng cách lên tới ~0,05 mph khi D → 0 làm đảo thứ tự top-10, kéo Recall@10 của IndexFlatL2 xuống 0,995 và chặn giả HNSW ở ~0,97.",
            ],
            accent=C_ACCENT_WARN, heading_pt=13.5, body_pt=12.8, space_after_pt=7.0,
        )
        add_section_column(
            slide, 6.95, 2.65, 5.55, 4.05,
            tag="N11_S12_FIX", heading="Ba bước tính chuẩn và đối chứng độ trễ",
            lines=[
                "1. Tính tập đối chiếu chuẩn bằng khoảng cách Euclid vét cạn trên NumPy float64.",
                "2. Tịnh tiến center(): trừ vector trung bình μ trước khi lập chỉ mục FAISS, giảm ||x||² hàng chục lần mà giữ nguyên khoảng cách Euclid.",
                "3. Tinh lọc refine_fp64: lấy 4k ứng viên từ IndexFlatL2 (float32) rồi tính lại khoảng cách float64 để xếp hạng top-k.",
                "Đánh giá Recall@10 theo chuẩn ANN-Benchmarks [15] với dung sai khoảng cách ε = 10⁻³.",
            ],
            accent=C_TEAL, heading_pt=13.5, body_pt=12.8, space_after_pt=6.0,
        )

    elif slide_num == 13:
        set_title_text(title_sh, "Băm LSH và giới hạn cài đặt Spark BRP")
        remove_body_shape(body_sh)

        add_formula_strip(
            slide, 0.85, 1.10, 11.65, 1.32,
            tag="N11_S13_EQ",
            title="LSH p-ổn định [12] & Khuếch đại [11]:",
            body="h_{a,b}(x) = floor((aᵀx + b) / r),   a ~ N(0, I_d),   b ~ U[0, r)    |    P_cand(p) = 1 − (1 − p^K)^L\nXác suất đụng độ Euclid p(D) = 1 − 2Φ(−r/D) − [2/(√(2π)·r/D)]·(1 − exp(−(r/D)²/2)), với r: độ rộng thùng, K: hàm AND, L: bảng OR.",
            accent=C_NAVY,
            font_pt=12.4,
        )

        add_section_column(
            slide, 0.85, 2.70, 5.55, 4.00,
            tag="N11_S13_THEORY", heading="Lý thuyết chuẩn: Khuếch đại AND + OR (K > 1, L > 1)",
            lines=[
                "Pha AND (nối K hàm băm): đẩy xác suất đụng độ điểm xa p₂^K về 0 để lọc ứng viên nhanh.",
                "Pha OR (L bảng băm độc lập): duy trì xác suất tìm trúng điểm gần 1 − (1 − p₁^K)^L ở mức cao.",
                "Đạt độ phức tạp dưới tuyến tính O(d · N^ρ · log N) với ρ = ln(1/p₁) / ln(1/p₂) < 1.",
                "Với độ đo Cosine (SimHash [13]): h_a(x) = sign(aᵀx), xác suất đụng độ 1 − θ(x, y)/π.",
            ],
            accent=C_TEAL, heading_pt=13.5, body_pt=12.8, space_after_pt=6.5,
        )
        add_section_column(
            slide, 6.95, 2.70, 5.55, 4.00,
            tag="N11_S13_SPARK", heading="Giới hạn Spark MLlib BRP-LSH (chỉ OR, K = 1)",
            lines=[
                "Thiếu pha AND (K = 1): ở d = 12, P_cand(D) = 1 − (1 − p(D))^L tăng cao cho cả điểm xa → giữ 65%–97% ứng viên (r = 2, 4, 8) và 82%–90% (r = 4) dù N tăng 141×.",
                "Spark dùng vector chiếu đơn vị và không dùng độ lệch b. Xác suất p(D) ở cột lý thuyết áp dụng cho hàm băm Datar.",
                "approxNearestNeighbors tạo 1 Spark job cho mỗi truy vấn (226–1.452 ms); approxSimilarityJoin tràn RAM driver ở 1,41M vector.",
            ],
            accent=C_ACCENT_WARN, heading_pt=13.5, body_pt=12.8, space_after_pt=6.5,
        )

    elif slide_num == 14:
        set_title_text(title_sh, "Tìm kiếm ANN với FAISS (IVF-PQ và HNSW)")
        body_sh.left, body_sh.top, body_sh.width, body_sh.height = (Inches(0.85), Inches(1.02), Inches(11.65), Inches(1.20))
        set_clean_bullets(
            body_sh,
            [
                "FAISS IVF-Flat & IVF-PQ [4]: K-means chia không gian thành n_list ô Voronoi và chỉ quét n_probe ô gần nhất; PQ mã hóa m đoạn 8-bit, tốn xấp xỉ N(m + 8) byte (gồm 8 byte ID mỗi vector).",
                "FAISS HNSW [14]: Duyệt tham lam ở các tầng trên, rồi mở rộng ứng viên ở tầng đáy theo efSearch.",
            ],
            font_pt=13.0,
            space_after_pt=5.0,
        )
        spec = SLIDE_14_TABLE
        add_styled_table(
            slide, spec["headers"], spec["rows"], spec["col_widths"],
            left_in=0.85, top_in=spec["top_in"], height_in=spec["height_in"],
            tag="N11_TBL_S14", header_pt=spec["header_pt"], font_pt=spec["font_pt"],
            note=spec["note"],
            title="Bảng 2: So sánh lý thuyết các phương pháp tìm kiếm tương đồng",
        )

    elif slide_num == 15:
        set_title_text(title_sh, "Tổng quan bốn nguồn dữ liệu thực nghiệm")
        remove_body_shape(body_sh)
        spec = SLIDE_15_TABLE
        add_styled_table(
            slide, spec["headers"], spec["rows"], spec["col_widths"],
            left_in=0.85, top_in=spec["top_in"], height_in=spec["height_in"],
            tag="N11_TBL_S15", header_pt=spec["header_pt"], font_pt=spec["font_pt"],
            note=spec["note"],
            title="Bảng 3: Tổng hợp quy mô và định dạng bốn nguồn dữ liệu",
        )

    elif slide_num == 16:
        set_title_text(title_sh, "Môi trường đo kiểm và tinh chỉnh Spark Tuning")
        body_sh.left, body_sh.top, body_sh.width, body_sh.height = (Inches(0.85), Inches(1.00), Inches(11.65), Inches(1.62))
        set_clean_bullets(
            body_sh,
            [
                "Kịch bản 2: aarch64, 4 CPU, 3,82 GiB, Java 11. VM Ubuntu: 6 vCPU, 7,75 GiB khi đo Spark Tuning, 15,62 GiB khi đo ANN toàn tập. ANN mở rộng: Windows x86_64, 16 CPU logic, 15,69 GiB. Hai môi trường ANN dùng Java 17.",
                "Tinh chỉnh 48 shuffle partitions (8 × 6 lõi) + AQE 16 MiB + Kryo rút thời gian export_windows 25% (47,75 s → 36,00 s) và giảm 34% RAM đỉnh (5.273 → 3.504 MiB) so với 8 partitions.",
            ],
            font_pt=12.6,
            space_after_pt=4.5,
        )
        add_fitted_figure(
            slide, FIG_3_5, 0.85, 2.86, 5.85, 3.88,
            tag="N11_FIG_S16",
            caption="Hình 3: Thời gian thực thi (a) và đỉnh RAM MiB (b) theo cấu hình Spark Tuning.",
        )
        add_styled_table(
            slide, SLIDE_16_TABLE["headers"], SLIDE_16_TABLE["rows"], SLIDE_16_TABLE["col_widths"],
            left_in=6.80, top_in=3.18, height_in=2.75,
            tag="N11_TBL_S16", header_pt=11.0, font_pt=10.8,
            title="Bảng 4: Chuyển vector (stride = 1) về Python Driver",
            note="Parquet trung gian + PyArrow tách dữ liệu khỏi heap JVM, vượt lỗi OOM trên 16,92M vector.",
            note_top_in=6.02,
        )

    elif slide_num == 17:
        set_title_text(title_sh, "Kịch bản 1: Kiểm toán và làm sạch GIGO")
        body_sh.left, body_sh.top, body_sh.width, body_sh.height = (Inches(0.85), Inches(1.00), Inches(11.65), Inches(1.45))
        set_clean_bullets(
            body_sh,
            [
                "Kiểm toán 24,03M bản ghi thô: METR-LA có 575.302 ô 0.0 (8,11%; 34 cảm biến lỗi ≥ 10%, đỉnh 10,45% lúc 00:00, cảm biến 718076 đạt 20,10%); PEMS-BAY hợp lệ 99,99% (521 ô 0.0, 868 điểm > 80 mph, 1 giờ DST).",
                "Gate A đối chiếu số dòng và số cửa sổ trên 532/532 cảm biến. Bản sạch vẫn có khoảng hở. Cửa sổ 12 mốc phải trải đúng 55 phút.",
            ],
            font_pt=12.8,
            space_after_pt=4.5,
        )
        add_fitted_figure(
            slide, FIG_3_1, 0.85, 2.66, 5.55, 4.10,
            tag="N11_FIG_S17",
            crop_frac=(0.0, 0.0, 0.50, 1.0),
            caption="Hình 4: Phân bố tỷ lệ mất tín hiệu 0.0 theo giờ trên METR-LA (trung bình 8,11%).",
        )
        add_styled_table(
            slide, SLIDE_17_TABLE["headers"], SLIDE_17_TABLE["rows"], SLIDE_17_TABLE["col_widths"],
            left_in=6.62, top_in=2.98, height_in=3.15,
            tag="N11_TBL_S17", header_pt=11.2, font_pt=11.0,
            title="Bảng 5: Kết quả làm sạch GIGO trên PySpark",
            note="Đầu ra không còn tốc độ lỗi. Nguồn: evidence_gate_a/summary.json.",
            note_top_in=6.22,
        )

    elif slide_num == 18:
        set_title_text(title_sh, "Kịch bản 2: Đối chứng Pandas và PySpark")
        body_sh.left, body_sh.top, body_sh.width, body_sh.height = (Inches(0.85), Inches(1.06), Inches(4.35), Inches(5.70))
        set_clean_bullets(
            body_sh,
            [
                "PEMS-BAY 1M, 5M, 10M, 16,94M dòng trên máy 4 CPU / 3,82 GiB RAM (5 lần lặp, tách khởi động JVM 3,08 s); checksum khớp ≤ 1,3×10⁻¹³.",
                "Mốc 1M–5M: Pandas nhanh hơn trên ba tác vụ của lượt đo này.",
                "Mốc 10M: PySpark nhanh hơn 1,40× ở GroupBy và 1,03× ở Rolling. Đọc và quét gần ngang nhau.",
                "Mốc 16,94M, rolling 60 phút: Pandas chạm ngân sách 3.200 MiB, đỉnh lấy mẫu 3.216,8 MiB. PySpark hoàn tất trong 4,180 s với 2.185 MiB.",
                "Mức tăng xấp xỉ 200 MiB mỗi triệu dòng được quan sát ở phép rolling của Pandas trong khoảng 1M–10M dòng trên máy này.",
            ],
            font_pt=12.0,
            space_after_pt=6.5,
            line_spacing=1.12,
        )
        add_fitted_figure(
            slide, FIG_KB2_TIME, 5.38, 1.06, 7.12, 2.82,
            tag="N11_FIG_S18_TIME",
            caption="Hình 5: Thời gian thực thi (Wall-clock Time) Pandas vs. PySpark (1M–16,94M dòng).",
        )
        add_fitted_figure(
            slide, FIG_KB2_RAM, 5.38, 4.02, 7.12, 2.82,
            tag="N11_FIG_S18_RAM",
            caption="Hình 6: Đỉnh bộ nhớ RAM (MiB) và điểm chạm ngưỡng 3.200 MiB của Pandas ở 16,94M dòng.",
        )

    elif slide_num == 19:
        set_title_text(title_sh, "Kịch bản 3: Exact KNN, Spark LSH và FAISS HNSW")
        body_sh.left, body_sh.top, body_sh.width, body_sh.height = (Inches(0.85), Inches(1.00), Inches(11.65), Inches(2.15))
        set_clean_bullets(
            body_sh,
            [
                "Chịu tải (stride = 1, chia ngẫu nhiên, 200 truy vấn): trung vị 3 lượt cùng cấu hình M=32, efC=40, efS=64. HNSW đạt 0,204 ms trên 6,28M METR-LA (113×) và 0,516 ms trên 16,92M PEMS-BAY (158× so với Exact KNN).",
                "Spark BRP-LSH (stride = 12): đạt Recall ≥ 0,90 cần giữ ≥ 57% ứng viên (65%–97% với r = 2, 4, 8; 82%–90% ở r = 4), trễ 226–1.452 ms; cache bảng băm tới 3.347,7 MiB và similarity join OOM ở 1,41M.",
                "Trên bản sạch, Recall@10 lần lượt là 0,998 (METR-LA) và 0,990 (PEMS-BAY). Các cửa sổ liền kề ở stride = 1 có thể trùng 11/12 mốc. Slide 20 trình bày phép đo chia theo thời gian có vùng đệm.",
            ],
            font_pt=12.0,
            space_after_pt=4.5,
            line_spacing=1.10,
        )
        add_fitted_figure(
            slide, FIG_3_6, 0.85, 3.24, 5.72, 3.55,
            tag="N11_FIG_S19_A",
            caption="Hình 7: Đánh đổi Recall@10 – độ trễ và bộ nhớ trên PEMS-BAY 1,41M (stride = 12).",
        )
        add_fitted_figure(
            slide, FIG_KB3_K7, 6.78, 3.24, 5.72, 3.55,
            tag="N11_FIG_S19_B",
            caption="Hình 8: Đường cong theo efConstruction trên 6,28M và 16,92M vector (stride = 1).",
        )

    elif slide_num == 20:
        set_title_text(title_sh, "Kịch bản 3 mở rộng: IVF và đồ thị 24D")
        add_textbox(
            slide, 0.85, 0.96, 11.65, 0.28,
            "Dữ liệu sạch, stride = 12, chia theo thời gian có vùng đệm. 200 truy vấn đánh giá và 50 truy vấn hiệu chỉnh ngưỡng Spark LSH.",
            tag="N11_S20_SUB", font_pt=10.6, italic=True, color=C_MUTED,
        )
        add_styled_table(
            slide, SLIDE_20_TABLE["headers"], SLIDE_20_TABLE["rows"], SLIDE_20_TABLE["col_widths"],
            left_in=0.85, top_in=1.62, height_in=3.35,
            tag="N11_TBL_S20", header_pt=10.8, font_pt=10.5,
            title="Bảng 6: Kết quả mở rộng theo phương pháp và số chiều (12D vs. +graph 24D)",
        )
        body_sh.left, body_sh.top, body_sh.width, body_sh.height = (Inches(0.85), Inches(5.10), Inches(7.05), Inches(1.78))
        set_clean_bullets(
            body_sh,
            [
                "PEMS-BAY 12D: IVF-Flat đạt Recall@10 = 0,9970 (0,268 ms). Chỉ mục 66,38 MiB, so với 379,13 MiB của HNSW.",
                "IVF-PQ (4 đoạn, 8 bit, nprobe = 16): chỉ mục 14,28 MiB ở 12D. Recall@10 theo khoảng cách float64: 0,595 (12D) và 0,375 (24D).",
                "HNSW 24D đạt Recall@10 0,9950 (0,130 ms), chỉ mục tăng 15%. Spark LSH nối theo lô hiệu chỉnh ngưỡng bằng 50 truy vấn riêng.",
            ],
            font_pt=11.0,
            space_after_pt=3.0,
            line_spacing=1.08,
        )
        add_fitted_figure(
            slide, FIG_3_8_24D, 8.05, 1.38, 4.45, 5.42,
            tag="N11_FIG_S20",
            caption="Hình 9: Đối chứng trên PEMS-BAY +graph 24D (1,24M vector).",
        )

    elif slide_num == 21:
        set_title_text(title_sh, "Kịch bản 4: Đồ thị Hàng Xanh và thời tiết")
        body_sh.left, body_sh.top, body_sh.width, body_sh.height = (Inches(0.85), Inches(1.00), Inches(11.65), Inches(1.78))
        set_clean_bullets(
            body_sh,
            [
                "Đồ thị Hàng Xanh có 20 nút, 14 cặp cung ngược chiều và 9 cung một chiều. Hướng của 9 cung một chiều đã được đối chiếu với OpenStreetMap.",
                "Kiểm định GIS tự động đạt 19/20 tiêu chí (14/15 Hàng Xanh và 5/5 kiểm tra cảm biến METR-LA), 0 lỗi, 1 cảnh báo duy nhất tại nút biên HX_20 (1.117,4 m, giữ liên thông hành lang Nam).",
                "Chuỗi thời tiết Open-Meteo (90 ngày, 2.160 giờ) ghi nhận 88/90 ngày mưa (696,5 mm), 898 giờ mưa (41,6%), 111 giờ ≥ 2,0 mm/h tập trung khung 13:00–17:00.",
            ],
            font_pt=12.4,
            space_after_pt=4.0,
            line_spacing=1.10,
        )
        add_fitted_figure(
            slide, FIG_DASH_GIS_HX, 0.85, 2.92, 5.75, 3.88,
            tag="N11_FIG_S21_A",
            crop_frac=(0.23, 0.04, 0.97, 0.54),
            add_border=True,
            caption="Hình 10: Bản đồ Folium cụm Hàng Xanh trên nền OpenStreetMap (14/15 tiêu chí Hàng Xanh đạt).",
        )
        add_fitted_figure(
            slide, FIG_3_1, 6.75, 2.92, 5.75, 3.88,
            tag="N11_FIG_S21_B",
            crop_frac=(0.50, 0.0, 1.0, 1.0),
            caption="Hình 11: Tổng lượng mưa ngày trong 90 ngày tại Hàng Xanh (tối đa 41,6 mm/ngày).",
        )

    elif slide_num == 22:
        set_title_text(title_sh, "Web Dashboard tương tác Streamlit và Folium")
        body_sh.left, body_sh.top, body_sh.width, body_sh.height = (Inches(0.85), Inches(1.08), Inches(3.85), Inches(5.65))
        set_clean_bullets(
            body_sh,
            [
                "Ứng dụng gồm 4 trang: Tổng quan pipeline, GIS Hàng Xanh & Thời tiết Open-Meteo, Benchmark Pandas vs. PySpark, và LSH/ANN Explorer (đủ 6 phương pháp và vector 24D).",
                "Benchmark và LSH/ANN đọc CSV thực nghiệm. Trang GIS đọc CSV nút, cung và thời tiết.",
                "Hiển thị rõ các trạng thái mem_limit, OOM hoặc skipped thay vì ẩn lỗi hoặc điền giá trị 0 giả.",
                "AppTest: 4/4 trang chạy không ngoại lệ. Nền OpenStreetMap được kiểm tra trực quan riêng.",
            ],
            font_pt=13.0,
            space_after_pt=8.5,
            line_spacing=1.14,
        )
        add_fitted_figure(
            slide, FIG_DASH_WEATHER, 4.88, 1.08, 3.72, 5.65,
            tag="N11_FIG_S22_1",
            crop_frac=(0.0, 0.0, 0.98, 0.56),
            add_border=True,
            caption="Hình 12a: Trang GIS & Thời tiết (thanh điều hướng 4 trang).",
        )
        add_fitted_figure(
            slide, FIG_DASH_LSH_CLEAN, 8.76, 1.08, 3.74, 5.65,
            tag="N11_FIG_S22_2",
            crop_frac=(0.21, 0.04, 0.98, 0.68),
            add_border=True,
            caption="Hình 12b: Trang LSH/ANN Explorer (16,93M vector).",
        )

    elif slide_num == 23:
        set_title_text(title_sh, "Kết luận và đối chiếu năm mục tiêu")
        remove_body_shape(body_sh)
        spec = SLIDE_23_TABLE
        add_styled_table(
            slide, spec["headers"], spec["rows"], spec["col_widths"],
            left_in=0.85, top_in=spec["top_in"], height_in=spec["height_in"],
            tag="N11_TBL_S23", header_pt=spec["header_pt"], font_pt=spec["font_pt"],
            title="Bảng 7: Tổng hợp kết quả theo 5 mục tiêu của đồ án",
        )

    elif slide_num == 24:
        set_title_text(title_sh, "Hạn chế hiện tại và hướng phát triển")
        remove_body_shape(body_sh)

        # Trình bày bằng 2 cột sạch tối giản (3 cặp đối ứng), không dùng 6 thẻ pastel
        add_textbox(slide, 0.85, 1.08, 5.55, 0.36, "Hạn chế hiện tại", tag="N11_S24_HL", font_pt=15.0, bold=True, color=C_ACCENT_WARN)
        add_rule(slide, 0.85, 1.46, 5.55, 0.035, "N11_S24_RL", C_ACCENT_WARN)

        add_textbox(slide, 6.95, 1.08, 5.55, 0.36, "Hướng phát triển tiếp theo", tag="N11_S24_HR", font_pt=15.0, bold=True, color=C_TEAL)
        add_rule(slide, 6.95, 1.46, 5.55, 0.035, "N11_S24_RR", C_TEAL)

        pairs = [
            (
                "1. Hạ tầng đơn máy (local[*])",
                "Các phép đo Spark chạy trên một máy đa lõi (4–16 CPU), chưa đánh giá trễ mạng shuffle/broadcast trên cụm nhiều Worker Node; nội suy GIGO 2 đầu chỉ phù hợp xử lý lô lịch sử.",
                "1. Cụm phân tán và xử lý luồng",
                "Triển khai lên cụm Spark đa node (YARN/Kubernetes), kết hợp Kafka + Spark Structured Streaming với bộ lọc nhân quả và FAISS cập nhật gia tăng.",
            ),
            (
                "2. Giới hạn Spark BRP-LSH (K = 1)",
                "Thiếu khuếch đại AND làm tỷ lệ ứng viên ở 12 chiều còn cao (65%–97% với r = 2, 4, 8) và tràn RAM driver khi similarity join trên quy mô triệu vector.",
                "2. Chỉ mục lai IVF-PQ + tinh lọc",
                "Thử tầng tinh lọc IndexRefineFlat hoặc tăng số đoạn PQ. Đo lại Recall@10, độ trễ và bộ nhớ để chọn cấu hình.",
            ),
            (
                "3. Thiếu chuỗi tốc độ thực địa Hàng Xanh",
                "Chưa có dữ liệu vận tốc 5 phút công khai giai đoạn 08–11/2026 tại TP.HCM để chạy hồi quy OLS định lượng tác động của mưa.",
                "3. Tích hợp dữ liệu TP.HCM và ST-GNN",
                "Kết nối luồng vận tốc từ Camera AI / API đô thị lên 37 cung Hàng Xanh để chạy OLS chuẩn 4 điều kiện; đưa Parquet sạch và ma trận W vào ST-GNN (DCRNN / Graph WaveNet).",
            ),
        ]
        for idx, (lh, lb, rh, rb) in enumerate(pairs):
            y = 1.66 + idx * 1.74
            add_textbox(slide, 0.85, y, 5.55, 0.30, lh, tag=f"N11_S24_LH{idx+1}", font_pt=13.2, bold=True, color=C_NAVY)
            add_textbox(slide, 0.85, y + 0.33, 5.55, 1.25, lb, tag=f"N11_S24_LB{idx+1}", font_pt=12.4, color=C_DARK)

            add_textbox(slide, 6.95, y, 5.55, 0.30, rh, tag=f"N11_S24_RH{idx+1}", font_pt=13.2, bold=True, color=C_NAVY)
            add_textbox(slide, 6.95, y + 0.33, 5.55, 1.25, rb, tag=f"N11_S24_RB{idx+1}", font_pt=12.4, color=C_DARK)
            if idx < 2:
                add_rule(slide, 0.85, y + 1.58, 11.65, 0.012, f"N11_S24_D{idx+1}", C_LINE)

    elif slide_num == 25:
        set_title_text(title_sh, "Tài liệu tham khảo chính")
        add_two_col_refs(slide, body_sh, (REFS_COL1, REFS_COL2))

    else:
        raise RuntimeError(f"Chưa định nghĩa nội dung cho Slide {slide_num}")


def main(*, selected_slides=KEEP_SLIDES, output_path=PPTX_PATH) -> int:
    if not SOURCE_PPTX_PATH.is_file():
        raise FileNotFoundError(f"Thiếu deck nguồn 26 slide: {SOURCE_PPTX_PATH}")
    prs = Presentation(str(SOURCE_PPTX_PATH))
    if len(prs.slides) != 26:
        raise RuntimeError(f"Kỳ vọng deck nguồn 26 slide nhưng đọc thấy {len(prs.slides)} slide.")
    if not selected_slides or tuple(sorted(set(selected_slides))) != tuple(selected_slides):
        raise ValueError("Danh sách slide phải không rỗng, không trùng và theo thứ tự tăng dần.")
    if selected_slides[0] < 1 or selected_slides[-1] > len(prs.slides):
        raise ValueError("Số slide được chọn nằm ngoài deck nguồn.")

    prs.core_properties.author = "Nhóm 11"
    prs.core_properties.last_modified_by = "Nhóm 11"

    updated = 0
    for slide_num, slide in enumerate(prs.slides, 1):
        remove_tagged_shapes(slide)
        build_slide_content(slide_num, slide)
        normalize_footer_and_number(slide, slide_num)
        # Xóa sạch ghi chú cũ (kể cả ký tự rác ‹#›) trước khi ghi Speaker Notes mới
        notes_slide = slide.notes_slide
        for sh in list(notes_slide.shapes):
            if sh.has_text_frame and sh.text_frame.text.strip() == "‹#›":
                sh.text_frame.text = ""
        notes_tf = notes_slide.notes_text_frame
        notes_tf.text = SPEAKER_NOTES[slide_num]
        updated += 1

    keep_presentation_slides(prs, selected_slides)
    out = Path(output_path)
    out.parent.mkdir(parents=True, exist_ok=True)
    prs.save(str(out))
    print(f"Đã cập nhật {updated} slide và lưu {len(prs.slides)} slide vào {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
