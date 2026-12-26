# ĐỒ ÁN MÔN HỌC: PHÂN TÍCH DỮ LIỆU LỚN (BIG DATA ANALYTICS)

## PIPELINE XỬ LÝ DỮ LIỆU LỚN GIAO THÔNG ĐỒ THỊ KHÔNG–THỜI GIAN BẰNG APACHE SPARK & LSH/ANN (METR-LA/PEMS-BAY VÀ CASE STUDY TP.HCM)

> **Đơn vị đào tạo:** Trường Đại học Công nghệ Thông tin (UIT) – ĐHQG-HCM (CITD)  
> **Giảng viên hướng dẫn:** TS. Hà Minh Tân  
> **Nhóm thực hiện:** Nhóm 11 *(4 thành viên – HK1, Năm học 2026–2027)*  
> **Trạng thái:** Đã hoàn thành và nộp đồ án (Báo cáo **64 trang**, Slide **26 trang**, Web Dashboard Streamlit **4 trang**, bộ kiểm thử **69/69 unit test PASS**).

---

## 1. Thành viên Nhóm 11

| STT (Lớp) | Họ và Tên | MSSV | Vai Trò Chuyên Trách Trong Đồ Án |
| :---: | :--- | :---: | :--- |
| 1 *(52)* | **Trần Hoàng Hôn** *(NT)* | `26410046` | Trưởng nhóm / PM, Kiến trúc đồ thị `OSMnx` TP.HCM, Mở đầu + Chương 1 & biên tập Báo cáo (PDF nộp `64` trang) |
| 2 *(55)* | **Nguyễn Duy Khang** | `26410055` | Kỹ sư **Apache Spark (PySpark) / Parquet** & Thuật toán tìm kiếm lớn (**KNN vs. LSH vs. ANN FAISS**), Chương 2 |
| 3 *(70)* | **Phạm Thành Trung** | `26410141` | Kỹ sư Dữ liệu (`METR-LA`, `PEMS-BAY`, `Open-Meteo`) & Pipeline tiền xử lý **GIGO** |
| 4 *(47)* | **Vũ Văn Duy** | `26410031` | Kỹ sư **Benchmark Pandas vs. PySpark (`1M–17M` dòng)**, **Web Dashboard (`Streamlit/Folium`)** & Slide/Video |

---

## 2. Cấu trúc Repository

### Mã nguồn & Dữ liệu

| Thư mục | Mục đích & Các thành phần chính |
| :--- | :--- |
| [`01_data_ingestion/`](01_data_ingestion/) | Thu thập dữ liệu giao thông thô (`METR-LA`, `PEMS-BAY`), kiểm toán GIGO thô, trích xuất đồ thị mạng lưới đường Hàng Xanh (`20` nút giao, `37` cạnh) bằng `OSMnx` và thu thập bối cảnh thời tiết `Open-Meteo`. |
| [`02_pyspark_gigo/`](02_pyspark_gigo/) | Pipeline tiền xử lý PySpark, kiểm tra môi trường (`spark_env_check.py`), Data Contract Parquet phân vùng theo `year_month`, làm sạch GIGO (`gigo_cleaning.py`), kiểm chứng Cổng A (`verify_gate_a.py`) và tinh chỉnh Spark (`spark_tuning.py`). |
| [`03_benchmarks_similarity/`](03_benchmarks_similarity/) | Khung đo kiểm tài nguyên (`benchmark_profiler.py`), benchmark **Pandas vs. PySpark (`1M → 17M` dòng)** (`benchmark_scaling_pandas_vs_spark.py`), tìm kiếm tương đồng cửa sổ trượt **Exact KNN vs. Spark LSH vs. FAISS (HNSW, IVF-Flat, IVF-PQ)** (`benchmark_knn_lsh_faiss.py`), đối chứng ghép cặp thô/sạch và biểu đồ kết quả (`figures/`). |
| [`04_hcm_dashboard/`](04_hcm_dashboard/) | Bản đồ GIS Folium (`build_gis_inspection_map.py`), kiểm chứng thực địa 20 nút Hàng Xanh, 207 cảm biến METR-LA và **Web Dashboard Streamlit 4 trang** (`app.py`, `views/`: Tổng quan, GIS & Thời tiết, Benchmark Explorer, LSH/ANN Explorer) kèm ảnh nghiệm thu (`nghiem_thu_anh/`). |
| [`data/`](data/) | Lưu bộ dữ liệu sạch GIGO đã phân vùng Parquet (`data/interim/metr_la_cleaned.parquet/`, `data/interim/pems_bay_cleaned.parquet/`) và báo cáo GIGO JSON. Dữ liệu CSV thô có thể tải lại bằng script trong `01_data_ingestion/`. |
| [`Tham khảo/`](Tham%20khảo/) | 15 tài liệu/bài báo khoa học gốc (IEEE/ACM/arXiv/VLDB) được trích dẫn trong báo cáo. |

### Hồ sơ Báo cáo & Trình bày cuối cùng

| Tệp tài liệu | Mô tả |
| :--- | :--- |
| [Báo cáo Đồ án - Nhóm 11.pdf](Nộp%20đồ%20án%20cuối%20kỳ%20-%20Nhóm%2011/01%20Quyển/Báo%20cáo%20Đồ%20án%20-%20Nhóm%2011.pdf) ([`.docx`](Nộp%20đồ%20án%20cuối%20kỳ%20-%20Nhóm%2011/01%20Quyển/Báo%20cáo%20Đồ%20án%20-%20Nhóm%2011.docx)) | Quyển Báo cáo hoàn chỉnh chuẩn CITD/UIT (**64 trang**, 45 bookmark Mục lục). |
| [Slide Báo cáo Đồ án - Nhóm 11.pdf](Nộp%20đồ%20án%20cuối%20kỳ%20-%20Nhóm%2011/02%20Trình%20bày/Slide%20Báo%20cáo%20Đồ%20án%20-%20Nhóm%2011.pdf) ([`.pptx`](Nộp%20đồ%20án%20cuối%20kỳ%20-%20Nhóm%2011/02%20Trình%20bày/Slide%20Báo%20cáo%20Đồ%20án%20-%20Nhóm%2011.pptx)) | Bộ slide thuyết trình chính thức (**26 slide** kèm Speaker Notes). |

---

## 3. Kiến trúc Hệ thống (Pipeline Big Data)

```text
[ LÕI DỮ LIỆU LỚN: METR-LA (~7.1M) & PEMS-BAY (~17M) ] ──┐
[ CASE STUDY TP.HCM: OSMnx (Hàng Xanh) + Open-Meteo  ] ──┼──> [ PySpark GIGO & Columnar Parquet ]
                                                                     │
          ┌──────────────────────────────────────────────────────────┴───────────────────────────────┐
          ▼                                                                                          ▼
[ BENCHMARK HIỆU NĂNG (1M -> 17M DÒNG) ]                                       [ TRUY VẤN LỚN & TRỰC QUAN HÓA ]
• Pandas đơn máy vs. PySpark phân tán                                          • KNN vét cạn vs. LSH vs. ANN (FAISS)
• Wall-clock Time, Peak RAM, Speedup                                           • Case Study TP.HCM (đồ thị + bối cảnh thời tiết) + Dashboard
```

> **Nguyên tắc ghép dữ liệu:** Không ghép thời tiết Hàng Xanh (TP.HCM) với dữ liệu tốc độ `METR-LA`/`PEMS-BAY` (California). Hồi quy mưa–tốc độ chỉ hợp lệ khi dữ liệu cùng khu vực và kỳ quan sát; trên Dashboard, dữ liệu Open-Meteo được trình bày làm bối cảnh GIS cho khu vực Hàng Xanh.

Nguồn và quy chuẩn tái tạo dữ liệu được ghi nhận chi tiết tại [01_data_ingestion/data_sources.md](01_data_ingestion/data_sources.md):
- **Tải dữ liệu thô (`data/raw/`):** Chạy [download_traffic_datasets.py](01_data_ingestion/download_traffic_datasets.py) (từ Zenodo record 5146275).
- **Chuyển đổi Parquet phân vùng tháng:** Tuân thủ [Data Contract](02_pyspark_gigo/parquet_schema_contract.md) bằng [csv_to_partitioned_parquet.py](02_pyspark_gigo/csv_to_partitioned_parquet.py) (6 cột: `timestamp` NTZ microsecond, `sensor_id`, `speed`, `hour`, `day_of_week`, `year_month`).
- **Làm sạch GIGO:** Chạy [gigo_cleaning.py](02_pyspark_gigo/gigo_cleaning.py) để xử lý giá trị 0 mất tín hiệu, nội suy khoảng thiếu ngắn và xuất bộ Parquet sạch tại `data/interim/*_cleaned.parquet/` (xem chi tiết quy tắc tại [GIGO.md](02_pyspark_gigo/GIGO.md)).

---

## 4. Hướng dẫn Cài đặt & Chạy nhanh

### 1. Tạo môi trường ảo và cài thư viện

```bash
python -m venv .venv
# Windows PowerShell:
.venv\Scripts\Activate.ps1
# Linux / macOS:
# source .venv/bin/activate

pip install -r requirements.txt
```

*(Chi tiết cấu hình Java / PySpark trên Windows xem tại [02_pyspark_gigo/ENV_SETUP.md](02_pyspark_gigo/ENV_SETUP.md).)*

### 2. Chạy bộ kiểm thử tự động (Unit Tests)

Trên Windows PowerShell, đặt `$env:PYTHONUTF8 = '1'` trước khi chạy:

```bash
python -B -m unittest discover -s 01_data_ingestion -p "test_*.py"
python -B -m unittest discover -s 02_pyspark_gigo -p "test_*.py"
python -B -m unittest discover -s 03_benchmarks_similarity -p "test_*.py"
python -B -m unittest discover -s 04_hcm_dashboard -p "test_*.py"
```

### 3. Khởi chạy Web Dashboard tương tác

```bash
streamlit run 04_hcm_dashboard/app.py
```

---

## 5. Điểm nhấn Kết quả Chính

- **Tiền xử lý GIGO & Kiểm chứng Cổng A:** Kiểm chứng độc lập toàn bộ `24,03M` bản ghi (`532` cảm biến từ `METR-LA` và `PEMS-BAY`) kèm checksum SHA-256 (`02_pyspark_gigo/verify_gate_a.py`).
- **Benchmark Pandas vs. PySpark (`1M → 17M` dòng):** Đo kiểm Wall-clock Time, Peak RAM và Speedup ở quy mô lớn trong [03_benchmarks_similarity/benchmark_results.csv](03_benchmarks_similarity/benchmark_results.csv).
- **Truy vấn tương đồng quy mô lớn (KNN vs. Spark LSH vs. FAISS):** Đánh đổi Recall@k và độ trễ trên 810 cấu hình mở rộng (`HNSW`, `IVF-Flat`, `IVF-PQ`, đặc trưng đồ thị `+graph 24D`) trong [03_benchmarks_similarity/knn_lsh_faiss_results.csv](03_benchmarks_similarity/knn_lsh_faiss_results.csv).
- **Trực quan hóa GIS & Dashboard:** Đồ thị thực địa 20 nút giao Hàng Xanh (`OSMnx`), 207 cảm biến `METR-LA`, bối cảnh thời tiết 90 ngày (`Open-Meteo`) và ứng dụng Streamlit 4 trang trực quan hóa toàn bộ kết quả.
