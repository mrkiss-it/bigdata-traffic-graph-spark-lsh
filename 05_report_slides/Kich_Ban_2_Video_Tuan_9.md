# KỊCH BẢN QUAY 2 VIDEO CUỐI KỲ: NHÓM 11
## MÔN: PHÂN TÍCH DỮ LIỆU LỚN (`BIG DATA ANALYTICS`), CITD / UIT

> **Cập nhật ngày `20/12/2026`:** Số liệu lấy từ quyển báo cáo Word/PDF (64 trang), bộ 26 slide, `69/69` unit test PASS trong gói nộp (`81/81` toàn repo), `knn_lsh_faiss_results.csv` (810 dòng, 6 phương pháp + `+graph 24D`) và lượt chuẩn `2befd6f5` (`benchmark_results.csv`).
> **Video Trình bày (`20–30 phút`, 26 slide, 4/4 thành viên):** Xem lời dẫn chi tiết từng slide tại [Kich_ban_bao_cao_26_slide.md](./Kich_ban_bao_cao_26_slide.md).  
> **Video Demo sản phẩm (`10–15 phút`, mục tiêu `12–14 phút`):** Sử dụng trực tiếp kịch bản & lệnh đã chạy kiểm chứng bên dưới.

---

## 0. NGUYÊN TẮC KHI QUAY

1. **Chỉ đọc con số đang hiện trên màn hình** (slide, terminal, file CSV/JSON hoặc Dashboard) và phải khớp với báo cáo và 26 slide.
2. **Mỗi con số luôn kèm nhãn lượt đo:** tên bộ dữ liệu, số vector, `stride=1` hay `stride=12`, dữ liệu thô hay sạch GIGO, `run_id`.
3. **Trả lời rõ 3 ý cốt lõi trong 2 phút đầu của cả hai video:**
   > *"Đầu vào là chuỗi vận tốc 5 phút của METR-LA (`7,09 triệu` dòng, 207 cảm biến) và PEMS-BAY (`16,94 triệu` dòng, 325 cảm biến) lưu Parquet phân vùng `year_month`, gom 12 bước liên tiếp thành vector cửa sổ trượt 60 phút (`span = 55 phút`). Đầu ra là 10 cửa sổ lịch sử tương tự nhất cùng các độ đo hiệu năng (`Wall-clock Time`, `Peak RSS`, `Recall@10`, độ trễ `ms`, `index_mb`). Đề tài tập trung vào pipeline Big Data (PySpark/Parquet) và tìm kiếm tương đồng (Exact KNN, Spark BRP-LSH, FAISS HNSW/IVF-Flat/IVF-PQ), **không huấn luyện mô hình dự báo sâu**. Đồ thị Hàng Xanh (OSMnx) và thời tiết 90 ngày (Open-Meteo) là case study GIS độc lập, không ghép OLS với dữ liệu Mỹ."*
4. **Dùng cờ `python -B` khi chạy lệnh demo trong gói nộp** để Python không sinh thư mục rác `__pycache__` vào `03 Sản phẩm/1. Bộ data + code/code/`.
5. **Nói rõ giới hạn bằng lời:** Spark chạy `local[*]` trên máy đơn; Spark BRP-LSH chỉ có khuếch đại OR (`K=1`) nên chỉ đo ở `stride=12`; chưa có dữ liệu vận tốc 5 phút cùng kỳ tại Hàng Xanh để ước lượng OLS.

---

## I. YÊU CẦU ĐÓNG GÓI & TÊN TỆP ĐÍCH (THEO CHECKLIST)

| Tiêu chí | Video 1: Trình bày đồ án (`02 Trình bày/`) | Video 2: Demo sản phẩm (`03 Sản phẩm/2. Video demo sản phẩm/`) |
| :--- | :--- | :--- |
| **Đường dẫn & Tên tệp nộp** | `02 Trình bày/Video Trình bày Đồ án - Nhóm 11.mp4` | `03 Sản phẩm/2. Video demo sản phẩm/Video Demo Sản phẩm - Nhóm 11.mp4` |
| **Thời lượng quy định** | **20 – 30 phút** (mục tiêu `21 – 24 phút`, bám 26 slide) | **10 – 15 phút** (mục tiêu `12 – 14 phút`) |
| **Thành viên tham gia** | **Bắt buộc đủ 100% 4 thành viên** (`Hôn`, `Khang`, `Trung`, `Duy`) | Vũ Văn Duy trình bày một mình toàn bộ video |
| **Chất lượng khuyến nghị** | `1920×1080`, `30 fps`, H.264 + AAC 48 kHz (`-16 LUFS`), bật webcam | `1920×1080`, `30 fps`, H.264 + AAC 48 kHz (`-16 LUFS`), chữ terminal ≥ `14 pt` |

---

## II. KỊCH BẢN DEMO SẢN PHẨM `12 – 14 PHÚT` (CÁC LỆNH ĐÃ CHẠY THỬ NGÀY `19/12/2026`)

### Chuẩn bị trước khi bấm nút Record (5 phút)
- [ ] Tắt thông báo Windows/Zalo/Messenger; phóng chữ Terminal (`14–16 pt`) và trình duyệt (`110%`); **đảm bảo máy có Internet** để nền bản đồ OpenStreetMap hiển thị sắc nét.
- [ ] Mở sẵn 3 cửa sổ:
  1. **VS Code** mở thư mục `Đồ án/Nộp đồ án cuối kỳ - Nhóm 11/03 Sản phẩm/1. Bộ data + code/` (thấy rõ cả `code/` và `data/`).
  2. **PowerShell Terminal** đứng tại `Đồ án/Nộp đồ án cuối kỳ - Nhóm 11/03 Sản phẩm/1. Bộ data + code/code/` (đã trỏ đúng `.venv`).
  3. **Trình duyệt** mở sẵn `http://localhost:8501`. Khởi động Streamlit **trước khi quay** bằng một **terminal PowerShell thứ hai** (để chạy nền, không quay cửa sổ này), đứng tại `code/`:
     `& $py -B -m streamlit run 04_hcm_dashboard\app.py`
- [ ] Mở sẵn terminal thứ ba (hoặc dùng lại terminal 2 sau khi tắt Streamlit) đứng tại thư mục gốc `Đồ án/` để chạy phân đoạn 5.
- [ ] Kiểm tra các tệp cần mở ở phân đoạn 2–3 đều tồn tại và mở sẵn trong tab VS Code để chuyển nhanh, tránh mất thời gian tìm.

### Bảng lệnh demo trên Windows PowerShell (`code/`)

> Đặt biến đường dẫn Python môi trường ảo một lần duy nhất trước khi quay:
> ```powershell
> $py = "..\..\..\..\.venv\Scripts\python.exe"
> ```
> *(Từ `code/` đi lên 4 cấp: `1. Bộ data + code` → `03 Sản phẩm` → `Nộp đồ án cuối kỳ - Nhóm 11` → `Đồ án`, nơi chứa `.venv`. Nếu cấu trúc thư mục khác, sửa số cấp `..` cho đúng.)*
> *(Nếu quay trên macOS/Linux từ thư mục gốc repo `Đồ án/`, kích hoạt `source .venv/bin/activate` rồi thay `& $py` bằng `python` và `$env:TEMP\gis_demo` bằng `/tmp/gis_demo`.)*

| Mốc thời gian | Phân đoạn | Thao tác & Lệnh chạy trực tiếp trên màn hình | Kết quả thật phải xuất hiện & Điểm nhấn thuyết minh |
| :---: | :--- | :--- | :--- |
| **00:00 – 02:00** | **1. Cấu trúc gói nộp, Môi trường Spark & 69/69 Unit Tests** | 1. Chỉ cây thư mục `code/` (`01_data_ingestion` → `04_hcm_dashboard`, `requirements.txt`, `README.md`) và `data/` (`raw/`, `interim/`, `external/`).<br>2. Chạy kiểm tra môi trường:<br>`& $py -B 02_pyspark_gigo\spark_env_check.py`<br>3. Chạy trọn bộ unit tests của gói nộp:<br>`foreach ($d in @('01_data_ingestion','02_pyspark_gigo','03_benchmarks_similarity','04_hcm_dashboard')) { & $py -B -m unittest discover -s $d -p "test_*.py" -v }` | - Đọc ngắn gọn **đầu vào / đầu ra / phạm vi không huấn luyện dự báo sâu** (Mục 0).<br>- `spark_env_check.py` hiện **`KẾT QUẢ: 5/5 PASS`** (đọc đúng số kiểm tra hiện trên màn hình; các thành phần được kiểm tra gồm Java, PySpark, PyArrow, FAISS và Parquet Snappy phân vùng `year_month`, theo đúng danh sách script in ra).<br>- Tổng unit tests trong gói nộp đạt **`69/69 PASS`** (`10` ingestion + `23` GIGO/Cổng A + `27` benchmark/similarity + `9` dashboard, gồm AppTest 4/4 trang). *(Nếu chạy thêm `05_report_slides` ở repo gốc là `81/81 PASS`.)* |
| **02:00 – 05:00** | **2. Kiểm chứng GIGO, Data Contract & Cổng A (`532/532` cảm biến)** | 1. Mở nhanh `02_pyspark_gigo/parquet_schema_contract.md`, `02_pyspark_gigo/gigo_cleaning.py` (hàm `clean_frame` có kiểm định `split_ts` và ngưỡng nội suy `≤ 3 bước = 15 phút`) và `02_pyspark_gigo/evidence_gate_a/summary.json`.<br>2. Mở `01_data_ingestion/gigo_audit_report.md` chỉ rõ `575.302` ô `0.0` (`8,11%`) trên METR-LA. | - Giải thích Data Contract 6 cột `TIMESTAMP_NTZ`, nén Snappy (`METR-LA: 69,4 → 9,8 MiB` nén `7,11×`; `PEMS-BAY: 81,8 → 25,4 MiB` nén `3,22×`).<br>- Trình bày kết quả làm sạch & xác nhận Cổng A (`532/532` cảm biến kèm SHA-256): `METR-LA` `7.094.304 → 6.543.256` (`24.254` nội suy, `551.048` loại, `11.016` gap); `PEMS-BAY` `16.937.700 → 16.937.179` (`868` nội suy, `521` loại, `393` gap gồm 1 giờ DST `12/03/2017`).<br>- Chỉ rõ trong `smoke_test_lsh_faiss.py` điều kiện bắt buộc `span = 55 phút` (`11 × 300 s`) để không nối cửa sổ qua gap/DST. |
| **05:00 – 08:30** | **3. Chạy ví dụ GIGO và xem benchmark** | 1. Chạy `python -B 02_pyspark_gigo/demo_gigo_query.py` từ `code/`. Chỉ vào số dòng nội suy và loại, 12 tốc độ của cửa sổ truy vấn, rồi 10 cửa sổ lịch sử có khoảng cách L2 nhỏ nhất.<br>2. Mở `03_benchmarks_similarity/benchmark_summary_pems_bay.md` (lượt chuẩn **`2befd6f5`**) và các biểu đồ `03_benchmarks_similarity/figures/benchmark_pems_bay_*.png`.<br>3. Mở `03_benchmarks_similarity/knn_lsh_faiss_results.csv` (`810` dòng, đủ 6 phương pháp) và `03_benchmarks_similarity/smoke_test_lsh_faiss.py` (chỉ rõ hàm `run_ivf_pq()` tính lại khoảng cách thật `float64` ngoài khối đo giờ và `split_windows()` chia `temporal` holdout không dồn mốc 23:55).<br>4. Mở `03_benchmarks_similarity/figures/knn_lsh_faiss_recall_latency.png`. | - **Kịch bản 2 (`run 2befd6f5`, aarch64 4 CPU / `3,82 GiB` RAM):** Mốc `1M` Pandas nhanh hơn. Chi phí khởi động SparkSession `3,08 s` được ghi riêng; đảo chiều ở `10M` (`GroupBy 1,40×`, `Rolling 1,03×`); tại `16,94M` dòng `rolling`, Pandas chạm `mem_limit` (đỉnh ghi nhận `≥ 3.216,8 MiB`) còn PySpark hoàn tất trong **`4,180 s`** với **`2.185 MiB`**. Mức tăng RSS xấp xỉ 200 MiB mỗi triệu dòng được quan sát ở rolling 1M–10M dòng trên máy đo.<br>- **Kịch bản 3 chính (`stride=1`, 200 truy vấn):** FAISS HNSW (`M=32, efC=40, efS=64`) nhanh hơn Exact KNN **`113×`** trên `6,28M` METR-LA (`0,204 ms`, `Recall@10 = 0,9965`) và **`158×`** trên `16,92M` PEMS-BAY (`0,516 ms`, `Recall@10 = 0,9740`); ổn định trên bản sạch GIGO (`0,998 / 0,213 ms` & `0,990 / 0,490 ms`). Giải thích Spark BRP-LSH chỉ đo `stride=12` do `K=1` giữ `57%–97%` ứng viên.<br>- **Kịch bản 3 mở rộng (`stride=12`, `temporal`, `--calib-queries 50`):** `IVF-Flat` đạt `Recall@10 = 0,9970` (`0,268 ms`, chỉ **`66,38 MiB`**, gọn hơn HNSW `5,7×`); `IVF-PQ` nén còn `14,28 MiB` nhưng Recall thật `fp64` tại `nprobe=16` đạt `0,5950` (12D) / `0,3750` (24D); `+graph 24D` giúp HNSW đạt `0,9950` (`0,130 ms`, chỉ mục tăng `15%`). |
| **08:30 – 13:00** | **4. Kiểm định GIS `--strict` & Demo trực tiếp Web Dashboard 4 trang (có nền OSM)** | 1. Chạy kiểm định GIS ra thư mục tạm:<br>`$tmp = Join-Path $env:TEMP "gis_demo"; $null = New-Item -ItemType Directory -Force $tmp; & $py -B 04_hcm_dashboard\build_gis_inspection_map.py --strict --output-dir $tmp`<br>2. Chuyển sang trình duyệt đã khởi chạy `streamlit run 04_hcm_dashboard/app.py` (`http://localhost:8501`), thao tác trực tiếp qua đủ **4 trang**:<br>• **Trang 1 (Tổng quan):** chỉ thẻ KPI 24,03M dòng & luồng 3 tầng.<br>• **Trang 2 (GIS Hàng Xanh / METR-LA & Thời tiết):** phóng to bản đồ nền **OpenStreetMap** cụm Hàng Xanh (`20` nút, `37` cung, `9` cung một chiều), chuyển tab METR-LA (`207` cảm biến) và biểu đồ 90 ngày mưa Open-Meteo (`898/2.160` giờ mưa, `27,81°C`).<br>• **Trang 3 (Benchmark Explorer):** xác nhận mặc định hiển thị lượt `2befd6f5`, đổi qua lại giữa Thời gian, Peak RAM và Speedup, chỉ điểm `mem_limit` của Pandas.<br>• **Trang 4 (LSH/ANN Explorer):** đổi giữa `METR-LA`, `PEMS-BAY`, bản sạch GIGO và `+graph 24D`, chỉ rõ cả 6 phương pháp (`Exact KNN`, `HNSW`, `IVF-Flat`, `IVF-PQ`, `Spark LSH`, `Spark LSH join`) cùng nhãn `skipped`. | - Log GIS hiện **`19 PASS / 1 WARN (HX_20: 1122 m) / 0 FAIL`**.<br>- Nhấn mạnh Dashboard đọc trực tiếp CSV/Parquet (không nhập tay), giữ tách biệt hoàn toàn dữ liệu Mỹ vs. bối cảnh TP.HCM (không chạy OLS chéo vùng) và hiển thị minh bạch mọi trường hợp `mem_limit` / `skipped`. |
| **13:00 – 13:30** | **5. Kiểm tra cổng gói nộp & Kết thúc** | 1. Chuyển về repo gốc rồi chạy nhanh kiểm tra cổng tự động:<br>`Set-Location ..\..\..\..`<br>`& .\.venv\Scripts\python.exe -B 05_report_slides\verify_submission_package.py --skip-tests`<br>2. Tóm tắt khả năng tái lập sạch sẽ của toàn bộ sản phẩm và chào kết thúc. | - Nêu rằng mã nguồn, dữ liệu, biểu đồ, Dashboard, báo cáo và slide đã được script kiểm tra đối chiếu. Mã nguồn và dữ liệu chạy được từ gói nộp `03 Sản phẩm/1. Bộ data + code/`; riêng script kiểm tra cổng nằm ở `05_report_slides/` của repo gốc, ngoài gói nộp. |

---

## II-B. LỜI THUYẾT MINH TỪNG PHÂN ĐOẠN (ĐỌC KHI THAO TÁC)

> Quy ước: **[Thao tác]** là việc làm trên màn hình, *in nghiêng trong dấu nháy* là lời nói. Cách đọc phiên âm nằm ngay sau thuật ngữ, dạng (đọc: …), ghi ở lần xuất hiện đầu tiên trong mỗi phân đoạn. Mọi số liệu lấy đúng từ bảng II phía trên; chỉ đọc con số đang hiện trên màn hình. Tốc độ đọc khoảng 130 từ/phút.

### Phân đoạn 1 (00:00 – 02:00): Cấu trúc gói nộp, môi trường, unit test
**[Mở VS Code, chỉ cây thư mục]**
> *"Xin chào thầy/cô, em là Vũ Văn Duy, nhóm 11, môn Phân tích dữ liệu lớn. Đây là video demo sản phẩm. Đầu vào của hệ thống là chuỗi vận tốc 5 phút của METR-LA (đọc: mét-tơ, eo-ây), 7,09 triệu dòng, 207 cảm biến, và PEMS-BAY (đọc: pem-s, bây), 16,94 triệu dòng, 325 cảm biến, lưu Parquet (đọc: pác-kê) phân vùng theo year_month (đọc: i-ơ mân-th). Chúng em gom 12 bước liên tiếp thành vector cửa sổ trượt 60 phút. Đầu ra là 10 cửa sổ lịch sử tương tự nhất cùng các độ đo Wall-clock Time (đọc: woa-clốc tai-m), Peak RSS (đọc: pích a-ét-ét), Recall@10 (đọc: ri-côn át mười), độ trễ và dung lượng chỉ mục. Đề tài tập trung vào pipeline (đọc: pai-lai) Big Data (đọc: biếc đây-ta) và tìm kiếm tương đồng, không huấn luyện mô hình dự báo sâu."*

**[Chỉ thư mục `code/` từ `01_data_ingestion` đến `04_hcm_dashboard`, rồi `data/`]**
> *"Thư mục code gồm bốn khối: thu thập dữ liệu, PySpark làm sạch GIGO, benchmark tìm kiếm tương đồng và dashboard. Thư mục data chia raw, interim và external."*

**[Chạy `spark_env_check.py`]**
> *"Trước hết kiểm tra môi trường Spark (đọc: spác). Kết quả hiện 5/5 PASS (đọc: pát)."*

**[Chạy vòng lặp unittest, để log chạy, chỉ dòng tổng kết]**
> *"Tiếp theo chạy toàn bộ unit test (đọc: diu-nít test) của gói nộp. Kết quả 69/69 PASS, gồm 10 test thu thập dữ liệu, 23 test GIGO (đọc: gi-gô) và Cổng A, 27 test benchmark (đọc: ben-chờ-mác) và 9 test dashboard (đọc: đách-boọc)."*

### Phân đoạn 2 (02:00 – 05:00): GIGO, Data Contract, Cổng A
**[Mở `gigo_audit_report.md`, chỉ dòng ô 0.0]**
> *"Dữ liệu thô có 575.302 ô giá trị 0.0 trên METR-LA, chiếm 8,11%. Kiểu lỗi này gọi là "rác vào, rác ra" (GIGO, đọc: gi-gô), nên chúng em phải xử lý trước khi tìm kiếm tương đồng."*

**[Mở `parquet_schema_contract.md`]**
> *"Data Contract (đọc: đa-ta con-trắc) gồm 6 cột kiểu TIMESTAMP_NTZ (đọc: tai-sờ-tem, en-ti-dét), nén Snappy (đọc: sờ-náp-pi). METR-LA giảm từ 69,4 xuống 9,8 MiB, nén 7,11 lần. PEMS-BAY giảm từ 81,8 xuống 25,4 MiB, nén 3,22 lần."*

**[Mở `gigo_cleaning.py`, cuộn đến `clean_frame`]**
> *"Hàm clean_frame (đọc: clin phờ-rêm) có kiểm tra split_ts (đọc: sờ-plít tê-ét) và chỉ nội suy tối đa 3 bước, tức 15 phút. Các dòng chưa khôi phục được sẽ bị loại. IQR (đọc: ai-kiu-a) chỉ dùng để đánh dấu, vì tốc độ thấp hợp lệ có thể là ùn tắc."*

**[Mở `evidence_gate_a/summary.json`]**
> *"Cổng A cho kết quả khớp 532/532 cảm biến, có kèm SHA-256 (đọc: sa hai trăm năm mươi sáu). METR-LA từ 7.094.304 còn 6.543.256 dòng: nội suy 24.254, loại 551.048, 11.016 khoảng trống. PEMS-BAY từ 16.937.700 còn 16.937.179 dòng: nội suy 868, loại 521, 393 khoảng trống, trong đó có 1 giờ chuyển giờ mùa hè (DST, đọc: đi-ét-ti) ngày 12/03/2017."*

**[Mở `smoke_test_lsh_faiss.py`, chỉ điều kiện span]**
> *"Mỗi cửa sổ phải có span đúng 55 phút, tức 11 bước nhân 300 giây. Nhờ vậy cửa sổ không bị nối qua chỗ thiếu dữ liệu hay giờ DST."*

### Phân đoạn 3 (05:00 – 08:30): Chạy ví dụ GIGO và xem benchmark

**[Chạy `python -B 02_pyspark_gigo/demo_gigo_query.py` từ `code/`]**
> *"Ở ví dụ nhỏ này, chúng em lấy dữ liệu một cảm biến METR-LA trong một tuần và chạy lại GIGO bằng PySpark. Kết quả bên dưới cho thấy số dòng được nội suy và số dòng bị loại. Cửa sổ truy vấn có 12 mốc tốc độ, hai đầu cách nhau đúng 55 phút. Exact KNN tính khoảng cách đến các cửa sổ trước đó và trả về 10 kết quả gần nhất. Đây là lượt minh họa. Các số độ trễ và Recall toàn tập lấy từ benchmark đã lưu."*
**[Mở `benchmark_summary_pems_bay.md` và các biểu đồ `benchmark_pems_bay_*.png`]**
> *"Đây là kết quả Pandas (đọc: pan-đớt) so với PySpark (đọc: pai-spác), lượt chuẩn 2befd6f5, đo trên máy aarch64 (đọc: ác-sáu-bốn) 4 CPU (đọc: xi-pi-diu), RAM (đọc: ram) 3,82 GiB (đọc: ghi-ga-bai). Ở mốc 1 triệu dòng, Pandas nhanh hơn trên lượt đo này. Thời gian khởi động SparkSession là 3,08 giây và được ghi riêng. Đến 10 triệu dòng thì đảo chiều: GroupBy (đọc: gờ-rúp bai) nhanh hơn 1,40 lần, Rolling (đọc: rôn-linh) 1,03 lần. Ở 16,94 triệu dòng, Pandas chạm giới hạn bộ nhớ mem_limit (đọc: mem lim-mít), đỉnh ghi nhận khoảng 3.216,8 MiB, còn PySpark hoàn tất trong 4,180 giây với 2.185 MiB. Ngưỡng này phụ thuộc RAM của máy đơn."*

**[Mở `knn_lsh_faiss_results.csv`, rồi `figures/knn_lsh_faiss_recall_latency.png`]**
> *"File kết quả có 810 dòng cho 6 phương pháp. Với stride=1 (đọc: sờ-trai bằng một) và 200 truy vấn, FAISS HNSW (đọc: phai-s, hát-en-ét-đáp-liu) nhanh hơn Exact KNN (đọc: ig-zắc ca-en-en) 113 lần trên METR-LA, độ trễ 0,204 ms, Recall@10 bằng 0,9965. Trên PEMS-BAY là 158 lần, 0,516 ms, Recall@10 bằng 0,9740. Trên bản sạch GIGO, kết quả vẫn ổn định: 0,998 với 0,213 ms và 0,990 với 0,490 ms."*
> *"Spark BRP-LSH (đọc: bê-a-pê eo-ét-hát) chỉ đo ở stride=12 vì chỉ có khuếch đại OR (đọc: o-a), K bằng 1, giữ lại từ 57% đến 97% ứng viên."*

**[Mở `smoke_test_lsh_faiss.py`, chỉ `run_ivf_pq()` và `split_windows()`]**
> *"Với IVF-PQ (đọc: ai-vi-ép pi-kiu), chúng em tính lại khoảng cách thật bằng float64 (đọc: phờ-lốt sáu mươi tư), phần này nằm ngoài đoạn bấm giờ. Còn phép chia temporal (đọc: tem-po-rồ) thì không dồn mốc 23:55 vào một phía."*

**[Quay lại bảng kết quả stride=12]**
> *"Ở stride=12, IVF-Flat (đọc: ai-vi-ép phờ-lát) đạt Recall@10 là 0,9970, độ trễ 0,268 ms, chỉ 66,38 MiB, nhỏ hơn chỉ mục HNSW 5,7 lần. Ở nprobe bằng 16, IVF-PQ có chỉ mục 12 chiều là 14,28 MiB và Recall là 0,5950. Với 24 chiều, Recall là 0,3750. HNSW 24 chiều đạt Recall 0,9950, độ trễ 0,130 ms và chỉ mục tăng khoảng 15%."*

### Phân đoạn 4 (08:30 – 13:00): Kiểm định GIS và Dashboard
**[Chạy lệnh `build_gis_inspection_map.py --strict`]**
> *"Chúng em kiểm định GIS (đọc: gi-ai-ét) ở chế độ strict (đọc: sờ-trích). Kết quả 19 PASS (đọc: pát), 1 WARN (đọc: oa-n) ở nút HX_20 (đọc: hát-ích, hai mươi) lệch 1.122 mét, 0 FAIL (đọc: phêu). Chúng em giữ nguyên cảnh báo này, không ẩn đi."*

**[Chuyển sang trình duyệt `localhost:8501`, Trang 1]**
> *"Dashboard (đọc: đách-boọc) gồm 4 trang. Trang Tổng quan hiển thị các thẻ KPI (đọc: ca-pi-ai) 24,03 triệu dòng và luồng xử lý ba tầng."*

**[Trang 2, phóng to bản đồ Hàng Xanh, chuyển sang tab METR-LA, rồi biểu đồ thời tiết]**
> *"Trang GIS hiển thị đồ thị Hàng Xanh trên nền OpenStreetMap (đọc: âu-pần strít-map): 20 nút, 37 cung, trong đó 9 cung một chiều. Tab METR-LA có 207 cảm biến. Biểu đồ Open-Meteo (đọc: âu-pần mê-tê-ô) 90 ngày ghi nhận 898 trên 2.160 giờ mưa, nhiệt độ trung bình 27,81 độ C. Đây là case study độc lập, chúng em không ghép OLS (đọc: âu-eo-ét) giữa dữ liệu Mỹ và TP.HCM."*

**[Trang 3, đổi Thời gian / Peak RAM / Speedup, chỉ điểm mem_limit]**
> *"Trang Benchmark Explorer (đọc: ben-chờ-mác ích-xờ-plo-rơ) mặc định hiển thị lượt 2befd6f5. Có thể đổi giữa thời gian, Peak RAM (đọc: pích ram) và Speedup (đọc: sờ-pít-áp). Đây là điểm Pandas chạm mem_limit."*

**[Trang 4, đổi METR-LA / PEMS-BAY / bản sạch GIGO / +graph 24D]**
> *"Trang LSH/ANN Explorer (đọc: eo-ét-hát, ây-en-en ích-xờ-plo-rơ) cho chọn bộ dữ liệu, bản thô hay sạch GIGO, và bật thêm đặc trưng đồ thị 24 chiều. Cả 6 phương pháp đều hiện ra, kể cả những dòng bị đánh dấu skipped (đọc: sờ-kíp-t)."*
> *"Toàn bộ số liệu trên dashboard được đọc thẳng từ file CSV (đọc: xi-ét-vi) và Parquet, không nhập tay."*

### Phân đoạn 5 (13:00 – 13:30): Kiểm tra cổng và kết thúc
**[Chạy `verify_submission_package.py --skip-tests` từ thư mục `Đồ án/`]**
> *"Cuối cùng em chạy script kiểm tra gói nộp, để đối chiếu báo cáo, slide, dữ liệu và mã nguồn. Em đọc trạng thái thực tế và giải thích những mục còn chờ."*
> *"Về giới hạn, Spark của nhóm chỉ chạy local[*] (đọc: lô-cồ, sao) trên một máy, Spark BRP-LSH chỉ đo được ở stride=12, và chưa có dữ liệu vận tốc 5 phút cùng kỳ tại Hàng Xanh nên chưa ước lượng được OLS. Em xin cảm ơn thầy/cô đã theo dõi."*

> **Lưu ý khi quay:** Đoạn log unit test dài có thể tăng tốc khi dựng hậu kỳ nhưng phải giữ dòng tổng kết `69/69 PASS` hiện rõ. Log có thể chứa dòng `ERROR ShutdownHookManager` khi Spark dọn thư mục tạm trên Windows; đây là nhiễu sau khi test đã `OK`, nhưng nên báo trước hoặc cắt khỏi cảnh quay để tránh hiểu nhầm là lỗi. Thời gian chạy test chưa được đo trong tài liệu này, nên chạy thử trước và nếu quá 1 phút thì quay cắt ghép.

### Người trình bày

**Toàn bộ video demo do một mình Vũ Văn Duy trình bày**, không phối hợp thành viên khác. Lời thuyết minh ở trên viết ở ngôi thứ nhất của Duy; các câu "chúng em" chỉ nhóm 11.

### Giải thích tham số, nhãn và hiển thị số liệu
- Số benchmark (`aarch64 4 CPU / 3,82 GiB`, lượt `2befd6f5`) là kết quả **đọc lại từ tệp đã đo**, không phải đo trực tiếp trên máy Windows đang quay. Nên nói rõ câu này khi đọc.
- Mẫu số của "8,11%" cần đối chiếu với `gigo_audit_report.md` và đọc đúng đơn vị hiển thị trong tệp.
- Do phân đoạn 3 và 4 nhiều số, ưu tiên mở **bảng tóm tắt** trong tệp thay vì chuyển nhiều tệp; số nào không kịp hiện thì bỏ khỏi lời đọc (xem nguyên tắc 0.1).
- Nếu log GIS có `1 WARN`, nói rõ WARN HX_20 (1.122 m) là cảnh báo đã biết, không phải lỗi.

### Phương án dự phòng khi quay
| Sự cố | Cách xử lý |
| :--- | :--- |
| Mất Internet (nền OSM không tải) | Nói rõ nền OSM cần mạng; chuyển sang ảnh bản đồ đã xuất trong thư mục output GIS nếu có, rồi quay lại sau. |
| Streamlit không khởi động | Chạy lại ở terminal thứ hai; nếu vẫn lỗi, dừng quay, sửa rồi quay lại phân đoạn 4. |
| Lệnh unit test chạy lâu | Quay cắt ghép (xem lưu ý trên), giữ nguyên dòng tổng kết. |
| Sai đường dẫn `$py` | Kiểm tra lại số cấp `..` theo ghi chú dưới biến `$py`. |

---

## III. QUY TRÌNH QUAY, GHÉP & CHUẨN HÓA ÂM LƯỢNG

1. **Quay Video Trình bày (`20–30 phút`, 4 thành viên):**
   - **Cách ít rủi ro nhất (Phương án A):** Họp Google Meet / MS Teams 4 người, 1 người chia sẻ toàn màn hình `Slide Báo cáo Đồ án - Nhóm 11.pptx` (26 slide), ghi bằng OBS (`1920×1080`, `30 fps`), cả 4 bạn bật mic + webcam và nối lời theo [Kich_ban_bao_cao_26_slide.md](./Kich_ban_bao_cao_26_slide.md).
   - **Dự phòng nếu lệch lịch (Phương án B):** Mỗi thành viên tự quay riêng phần slide của mình (`1920×1080`, bật webcam góc phải), rồi ghép và chuẩn hóa âm lượng `-16 LUFS` bằng `05_report_slides/video_tools/ghep_video.sh` (macOS/Linux/Git Bash có `ffmpeg`):
     ```bash
     bash 05_report_slides/video_tools/ghep_video.sh \
       -o "Nộp đồ án cuối kỳ - Nhóm 11/02 Trình bày/Video Trình bày Đồ án - Nhóm 11.mp4" \
       01_Hon_S1-7.mp4 02_Khang_S8.mp4 03_Trung_S9-11.mp4 04_Khang_S12-14.mp4 \
       05_Trung_S15-17.mp4 06_Duy_S18.mp4 07_Khang_S19-20.mp4 08_Duy_S21-26.mp4
     ```
2. **Quay Video Demo (`10–15 phút`):**
   - Quay 1 mạch bằng OBS (`1920×1080`, `30 fps`), có thể chạy qua `ghep_video.sh` với 1 clip để chuẩn hóa âm lượng `-16 LUFS` và `faststart` rồi lưu đúng vào:
     `Nộp đồ án cuối kỳ - Nhóm 11/03 Sản phẩm/2. Video demo sản phẩm/Video Demo Sản phẩm - Nhóm 11.mp4`.
3. **Rà soát cuối trước khi tải lên Google Drive:**
   - Đóng toàn bộ cửa sổ Word / PowerPoint để không còn tệp khóa tạm `~$*.docx` / `~$*.pptx`.
   - Chạy `python -B 05_report_slides/verify_submission_package.py` và xác nhận mọi mục đều PASS (kể cả thời lượng 2 file MP4).
   - Xóa sạch mọi bản nháp cũ trên Google Drive lớp và **chỉ giữ duy nhất 1 phiên bản cuối cùng**.
