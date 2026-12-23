# CHƯƠNG 3. TRIỂN KHAI HỆ THỐNG, THỰC NGHIỆM & ĐÁNH GIÁ
## KẾT QUẢ THỰC NGHIỆM TRÊN METR-LA, PEMS-BAY, HỆ THỐNG ĐỐI CHỨNG VÀ CASE STUDY TP.HCM

> **Bàn giao Cổng A của Trung — 11/12/2026 (đã tích hợp vào Word/Slide):** Đã kiểm chứng độc lập trên toàn bộ hai nguồn `[T1]` (và tái lập khớp 100% từ nguồn `[K2]`) cùng hai Parquet sạch: số hàng, nội suy, gap/DST và số cửa sổ khớp tuyệt đối; quy tắc 12 mốc trong 55 phút không nối qua gap. [Báo cáo](../02_pyspark_gigo/Xac_nhan_Cong_A_2026-12-11.md), [JSON và SHA-256](../02_pyspark_gigo/evidence_gate_a/summary.json). Phép ghép cặp 10K ngày 06/12 giữ nguồn cục bộ và không được chạy lại trong lượt này.

> **Trạng thái bản thảo:** Đã hợp nhất Cổng B qua PR #15 và Cổng A qua PR #16. Đợt kiểm thử ngày `13/12` ghi nhận `28/28` unit test (mốc lưu trữ; ngày `19/12`: `69/69` ở `01`–`04`, `81/81` khi thêm `05`, 0 skip) và AppTest đủ 4 trang. Ngày `14/12`, Duy ghi nhận kiểm tra trực quan 24 mục và bàn giao 8 ảnh; mục L5 là `PASS*` do hai ô Exact KNN khác mẫu tổng hợp. Xem [biên bản nghiệm thu](../04_hcm_dashboard/nghiem_thu_dashboard.md) và [checklist truy vết](./Checklist_Doi_Chieu_So_Lieu_Bao_Cao.md). Bản cuối vẫn cần review chéo và xác nhận của nhóm.
> **Cập nhật Tuần 7–8:** Pipeline và Parquet GIGO đã merge qua PR #12; kết quả K7 `stride=1` trên dữ liệu thô đã merge qua PR #11; đối chứng `raw/clean` quy mô lớn `[K7]` (75 dòng `status=ok`, 6 `run_id` ngày `09/12`) đã merge qua **PR #15** (§3.4.2(d)) kèm kiểm toán số cửa sổ (`+150.886` METR-LA, `+5.006` PEMS-BAY); Trung đã xác nhận Cổng A về dữ liệu và cửa sổ K7 ngày 11/12.

---

## 3.1. MÔ TẢ CHI TIẾT DỮ LIỆU ĐA NGUỒN VÀ HẠ TẦNG TRIỂN KHAI

### 3.1.1. Tổng hợp quy mô và chuẩn hóa lưu trữ 4 nguồn dữ liệu
Đề tài vận hành đồng thời bốn nguồn dữ liệu (chuẩn hóa tại [data_sources.md](../01_data_ingestion/data_sources.md) và [Data Contract [K2]](../02_pyspark_gigo/parquet_schema_contract.md)):

| Nguồn dữ liệu | Số lượng & Mốc thời gian | Dung lượng CSV → Parquet | Đặc tả kỹ thuật & Vai trò thực nghiệm |
| :--- | :--- | :--- | :--- |
| **`METR-LA`** (Los Angeles) | `207` cảm biến × `34.272` mốc (`03–06/2012`) = **`7.094.304`** dòng | `69,4 MiB` → **`9,8 MiB`** (giảm `7,1×`, `4` partitions) | Lưới 5 phút liên tục; `TIMESTAMP_NTZ`; `575.302` ô `0.0` (`8,11%`) phục vụ KB1 & KB3 (`6,28M` vector `stride=1`) |
| **`PEMS-BAY`** (Vịnh San Francisco) | `325` cảm biến × `52.116` mốc (`01–06/2017`) = **`16.937.700`** dòng | `81,8 MiB` → **`25,4 MiB`** (giảm `3,2×`, `6` partitions) | Lưới 5 phút (khuyết 1 giờ DST `12/03/2017`); phục vụ KB1, KB2 (`1M–17M` dòng) & KB3 (`16,92M` vector `stride=1`) |
| **Đồ thị Hàng Xanh** (`OSMnx`) | `20` nút (`HX_01`–`HX_20`), `37` cung đường (`12,707 km` có hướng) | CSV/GraphML (`400` ô ma trận $W$) | Hệ chiếu UTM 48N (`EPSG:32648`); 14 cặp 2 chiều + 9 cung 1 chiều; $\sigma = 626{,}83\text{ m}$; phục vụ KB4 & Dashboard |
| **Khí tượng `Open-Meteo`** (TP.HCM) | `90` ngày (`16/08–13/11/2026`) × 24h = **`2.160`** bản ghi | CSV `2.160` dòng (`4` biến khí tượng) | Múi giờ `Asia/Ho_Chi_Minh`; `898` giờ mưa; làm lớp bối cảnh GIS KB4 (**không ghép chéo OLS**) |

### 3.1.2. Kiểm định môi trường và Tinh chỉnh cấu hình Spark Tuning (`[K1]`, `[K4]`)
Môi trường thực thi được kiểm chứng `6/6 PASS` qua [spark_env_check.py](../02_pyspark_gigo/spark_env_check.py) ([ENV_SETUP.md](../02_pyspark_gigo/ENV_SETUP.md)): Python 3.10–3.12, PySpark 3.5.9–3.5.10, Java 11/17, PyArrow 25.0.1–26.0.1, Pandas 2.3.3, FAISS CPU 1.16.0. Thông số phần cứng theo từng kịch bản:
* **Kịch bản Benchmark Pandas vs. PySpark (`[D3]`):** Máy `aarch64`, 4 CPU logic, 3,82 GB RAM, OpenJDK 11.0.33, PySpark 3.5.9 (`--mem-limit-mb` kiểm soát ngưỡng tràn bộ nhớ).
* **Kịch bản Tuning Spark & Sơ bộ LSH/FAISS (`[K4]`, `[K6]`):** Máy VM Ubuntu 24.04 x86_64, 6 vCPU, 7,75 GiB RAM, OpenJDK 17.0.21, PySpark 3.5.9 (đã nâng cấp lên 16 GB / 15,6 GiB cho mẻ Tuần 7).
* **Kịch bản 3 mở rộng IVF và đồ thị 24D:** Máy x86_64, 16 CPU logic, 15,69 GB RAM, Java 17.0.9, PySpark 3.5.10.

Theo kết quả quét tham số tại [spark_tuning.py](../02_pyspark_gigo/spark_tuning.py) (`spark_tuning_results.csv`, Run `4f0bc93b` qua 4 lát cắt `1M → 16,94M` dòng `PEMS-BAY`, median 3 lần đo), cấu hình **`tuned`** (`shuffle.partitions = 48 = 8 × số lõi`, `AQE = true`, `advisoryPartitionSizeInBytes = 16m`, `KryoSerializer`, Arrow bật + tắt fallback) khắc phục điểm nghẽn 8 partition cố định của `k1_baseline`: ở mốc `16,94M` dòng, nhanh hơn **`1,18×–1,33×`** và giảm RAM đỉnh **`31–40%`** (`export_windows` từ `47,75s / 5.273 MB` xuống `36,00s / 3.504 MB`, xem [Hình 3.1](./figures/fig_3_5_spark_tuning_scaling.png)). Kết quả quét số partition (`spark_tuning_sweep.csv`: `24 / 48 / 96 / 200`) xác nhận mốc `48` đạt tốc độ và RAM tối ưu cho hai tác vụ `vectorize_windows` (`10,21s / 2.643 MB`) và `export_windows` (`34,15s / 3.728 MB`).

Đặc biệt, việc chuyển đường đưa vector về Python trong `windows_to_numpy()` từ `toPandas()` sang **Parquet trung gian (12 cột `float32` + PyArrow)** giúp tách RAM khỏi heap JVM: giảm RAM đỉnh trên `METR-LA` `6.275.355` vector từ `6.265 MB` (`53,0s`) xuống `3.422 MB` (`22,8s`) và cho phép xuất trọn vẹn `16.924.298` vector `PEMS-BAY` trong `51,4s / 3.893 MB` với `driver=2g` (thay vì lỗi `OutOfMemoryError: Java heap space` khi dùng `toPandas()`).

---

## 3.2. KỊCH BẢN 1: KIỂM TOÁN DỮ LIỆU & TIỀN XỬ LÝ GIGO TRÊN PYSPARK

### 3.2.1. Kết quả kiểm toán chất lượng dữ liệu thô theo cảm biến và khung giờ (`[T3]`)
Bảng thống kê tổng hợp từ [gigo_audit_report.md](../01_data_ingestion/gigo_audit_report.md) trên toàn bộ $24.032.004$ ô dữ liệu giao thông thô:

| Chỉ số kiểm toán | METR-LA (207 cảm biến) | PEMS-BAY (325 cảm biến) | Nhận xét kỹ thuật |
| :--- | :---: | :---: | :--- |
| Tổng số ô (mốc × cảm biến) | `7.094.304` (`34.272` mốc) | `16.937.700` (`52.116` mốc) | Lưới thời gian 5 phút |
| Quan sát hợp lệ $(0 < s \le 80\text{ mph})$ | `6.519.002` (`91,8906%`) | `16.936.311` (`99,9918%`) | PEMS-BAY sạch hơn rõ rệt |
| Giá trị `0.0` (Zero Sentinel) | **`575.302` (`8,1094%`)** | `521` (`0,0031%`) | Mất tín hiệu phần cứng; không phải kẹt xe |
| Giá trị `NaN / ±Inf` | `0` (`0,0000%`) | `0` (`0,0000%`) | Không có NaN tường minh trong CSV |
| Ngoại lai vật lý ($<0$ hoặc $>80\text{ mph}$) | `0` (`0,0000%`) | **`868` (`0,0051%`)** | Cần chuyển null trước khi phân tích |
| Miền vận tốc hợp lệ (`Min / Q1 / Median / Q3 / Max`) | `0,33 / 57,125 / 63,22 / 66,50 / 70,00` | `3,00 / 62,10 / 65,30 / 67,50 / 80,00` | Đơn vị mph |
| Hàng rào IQR (`[Low; High]`) | `[43,0625; 80,5625]` (`IQR = 9,375`) | `[54,00; 75,60]` (`IQR = 5,40`) | Cờ rà soát hiện tượng ùn tắc thật |
| Số điểm ngoài hàng rào IQR | `781.075` (`11,98%` hợp lệ) | `1.536.246` (`9,07%` hợp lệ) | Giữ lại để không mất mẫu kẹt xe |

Phân tích sâu từ `metr-la_hourly_audit.csv` và `metr-la_sensor_audit.csv`:
1. Mọi cảm biến trong `207` cảm biến `METR-LA` đều có tối thiểu **`6,27%`** giá trị `0.0` (trung vị `6,97%`) do các giai đoạn sập tín hiệu đồng loạt toàn mạng.
2. Theo giờ ghi nhận, tỷ lệ `0.0` đạt đỉnh lúc **`00:00` (`10,45%`)** và duy trì cao buổi sáng (`08:00–09:00` đạt `10,06%`), giảm thấp nhất lúc `20:00` (`3,96%`).
3. Có **`34` cảm biến lỗi $\ge 10\%$** và **`8` cảm biến lỗi $\ge 15\%$**, dẫn đầu là `718076` (`20,10%`), `716939` (`18,86%`), `760987` (`16,14%`), `716955` (`15,68%`), `769418` (`15,61%`). Trong khi đó, `PEMS-BAY` có tối đa `0,0077%` (`4` ô/cảm biến) nhưng có khoảng nhảy 1 giờ DST `2017-03-12 01:55 → 03:00` cần lọc bằng điều kiện `span = 55 phút` khi tạo cửa sổ trượt.

### 3.2.2. Tác động lên cửa sổ trượt & kiểm chứng sau làm sạch GIGO (`[T4]`, `[T5]`)
Trên dữ liệu thô `METR-LA`, loại bỏ cửa sổ chứa `0.0` làm mất **`11,38%`** mẫu ở `stride=12` (từ `591.192` xuống `523.899` cửa sổ) và giữ lại `6.275.355` cửa sổ ở `stride=1`. Pipeline GIGO và các bộ Parquet đã có trên `main` qua PR #12; báo cáo hiện ghi nhận:

| Bộ dữ liệu | Dòng đầu vào | Điểm nội suy | Dòng chưa khôi phục bị loại | Dòng đầu ra |
| :--- | ---: | ---: | ---: | ---: |
| `METR-LA` | `7.094.304` | `24.254` | `551.048` | `6.543.256` |
| `PEMS-BAY` | `16.937.700` | `868` | `521` | `16.937.179` |

Báo cáo GIGO không ghi nhận speed null/NaN, không dương hoặc trên `80 mph` trong đầu ra. Tuy nhiên, kiểm toán lưới 5 phút và nguồn gốc khoảng thiếu ở cục bộ ngày `06/12/2026` ([bao_cao_bo_sung_week4.md](../data/interim/audit_week4/bao_cao_bo_sung_week4.md), `gap_origin_audit.py`) chỉ ra **lưới thời gian sạch không còn liên tục tuyệt đối**:
* **`METR-LA` sạch (`6.543.256` dòng, `207` cảm biến):** `0` timestamp trùng, `0` bước lệch khỏi lưới 5 phút, nhưng phát sinh **`11.016` khoảng gián đoạn** với **`549.235` mốc thiếu nội bộ** (100% là hàng `0.0` không khôi phục được bị loại, cộng `1.813` hàng `0.0` bị loại ở đầu/cuối ngoài khoảng clean = `551.048`).
* **`PEMS-BAY` sạch (`16.937.179` dòng, `325` cảm biến):** `0` timestamp trùng, `0` bước lệch lưới, có **`393` khoảng gián đoạn** với **`4.421` mốc thiếu nội bộ**, gồm **`3.900` mốc thiếu sẵn trong raw** (`12` mốc × `325` cảm biến chuyển giờ DST ngày `12/03/2017`) và **`521` hàng `> 80 mph`** bị loại; tổng `868` điểm nội suy gồm `521` zero và `347` ngoại lai.

Do đó, bộ tạo cửa sổ trượt phải kiểm tra điều kiện khoảng thời gian `end_ts - start_ts = 55 phút` (`11 × 5 phút`), không được nối bắc qua khoảng thiếu. Kết quả kiểm chứng độc lập trên toàn bộ 532 cảm biến (Cổng A, PR #16, `verify_gate_a.py`) và đối chứng quy mô lớn trên tập sạch (Cổng B, PR #15) đã hoàn tất và trình bày chi tiết tại §3.4.2(d).

---

## 3.3. KỊCH BẢN 2: BENCHMARK HIỆU NĂNG TÍNH TOÁN (PANDAS VS. PYSPARK 1M–17M DÒNG)

Kịch bản sử dụng [benchmark_scaling_pandas_vs_spark.py](../03_benchmarks_similarity/benchmark_scaling_pandas_vs_spark.py) với module `benchmark_profiler.py` trên `PEMS-BAY` (`1M`, `5M`, `10M`, `16.937.700` dòng; Run `2befd6f5`, median 5 lần chạy sau 1 warm-up; máy `aarch64`, 4 CPU logic, 3,82 GB RAM; Spark startup median `3,08s` tách riêng). Tổng hợp từ [benchmark_summary_pems_bay.md](../03_benchmarks_similarity/benchmark_summary_pems_bay.md):

| Số dòng | Tác vụ | Pandas (s) | PySpark (s) | Speedup | Pandas RAM (MB) | PySpark RAM (MB) |
| ---: | :--- | ---: | ---: | ---: | ---: | ---: |
| `1.000.000` | Đọc + quét | `0,016` | `0,127` | `0,12×` | `228` | `527` |
| `1.000.000` | GroupBy cảm biến × giờ | `0,049` | `0,192` | `0,26×` | `292` | `655` |
| `1.000.000` | Rolling mean 60 phút | `0,206` | `0,374` | `0,55×` | `386` | `827` |
| `5.000.000` | Đọc + quét | `0,065` | `0,123` | `0,53×` | `576` | `527` |
| `5.000.000` | GroupBy cảm biến × giờ | `0,210` | `0,269` | `0,78×` | `773` | `893` |
| `5.000.000` | Rolling mean 60 phút | `1,134` | `1,450` | `0,78×` | `1.123` | `1.161` |
| `10.000.000` | Đọc + quét | `0,125` | `0,126` | `0,99×` | `839` | `549` |
| `10.000.000` | GroupBy cảm biến × giờ | `0,417` | `0,298` | **`1,40×`** | `1.371` | `993` |
| `10.000.000` | Rolling mean 60 phút | `2,506` | `2,435` | **`1,03×`** | `2.154` | `1.638` |
| `16.937.700` | Đọc + quét | `0,199` | `0,155` | **`1,29×`** | `1.343` | **`566`** |
| `16.937.700` | GroupBy cảm biến × giờ | `0,837` | `0,498` | **`1,68×`** | `2.450` | **`1.153`** |
| `16.937.700` | Rolling mean 60 phút | **`mem_limit`** | **`4,180`** | **—** | **`≥ 3.216,8`** | **`2.185`** |

**Ba pha quy luật & Phân tích kỹ thuật (`[D5]` — chi tiết tại [draft_c3_benchmark_analysis.md](./draft_c3_benchmark_analysis.md)):**
1. **Pha 1 (`1M–5M` dòng):** Pandas nhanh hơn `1,8×–8,2×` ở mốc `1M` vì Spark chịu chi phí cố định DAG/JVM (`~527 MB` nền, `~120 ms`).
2. **Pha 2 (`10M` dòng — Điểm đảo chiều quy mô):** PySpark vượt lên ở cả `GroupBy` (`1,40×`) và `Rolling` (`1,03×`) cùng đỉnh RAM thấp hơn rõ rệt.
3. **Pha 3 (`16,94M` dòng, giới hạn bộ nhớ):** Ở *rolling 60 phút* trên máy aarch64, RSS đỉnh của Pandas là `386`, `1.123` và `2.154 MiB` tại `1M`, `5M` và `10M` dòng. Mức tăng xấp xỉ `200 MiB/mỗi triệu dòng` chỉ mô tả khoảng đã đo. Tại `16,94M` dòng, lượt `2befd6f5` chạm ngân sách `3.200 MiB` (`mem_limit`, đỉnh lấy mẫu `3.216,8 MiB`) còn PySpark hoàn tất trong `4,180 s` với `2.185 MiB`. Lượt `53585bbd` ghi trạng thái `killed`. Điểm dừng phụ thuộc tác vụ, cấu hình máy và giới hạn khi chạy.
4. **Kiểm chứng tính đúng, độ dao động & tinh chỉnh Spark:** Checksum hai engine khớp tới chữ số thứ `13` (sai lệch tương đối `≤ 1,3×10⁻¹³`). Độ dao động giữa 5 lần lặp ở tác vụ nhỏ (`< 0,5 s`) đạt tới `57%` với PySpark nhưng giảm còn `~15%` (PySpark) và `~5%` (Pandas) từ `10M` dòng; theo `[K4]`, cấu hình `tuned` chỉ làm `GroupBy`/`Rolling` đổi `0,92–1,18×` nên kết luận quy mô không đổi.

---

## 3.4. KỊCH BẢN 3: THỰC NGHIỆM TÌM KIẾM LÁNG GIỀNG (EXACT KNN VS. SPARK LSH VS. FAISS HNSW)

### 3.4.1. Kết quả đo sơ bộ (`10.000 → 1.410.754` vector) & Khắc phục `float32` (`[K3]`, `[K6]`)
Sử dụng [benchmark_knn_lsh_faiss.py](../03_benchmarks_similarity/benchmark_knn_lsh_faiss.py) (Run `20261125T174133Z`, $w=12$, $\text{stride}=12$, $k=10$, `200` truy vấn `seed=11`, dung sai $\varepsilon = 10^{-3}$; Spark LSH đo `30` truy vấn đơn đầu). Số liệu 90 dòng sơ bộ (trong tổng số `810` dòng thực nghiệm thuộc `36` lượt chạy tại [knn_lsh_faiss_results.csv](../03_benchmarks_similarity/knn_lsh_faiss_results.csv)), tóm tắt trong [knn_lsh_faiss_prelim_log.md](../03_benchmarks_similarity/knn_lsh_faiss_prelim_log.md) và [Hình 3.6](./figures/fig_3_6_knn_lsh_faiss_tradeoff.png):

| Tập dữ liệu | $N$ vector | Phương pháp | Recall@10 | Ứng viên | Trễ TB / p95 (ms) | Build (s) | Index (MiB) |
| :--- | ---: | :--- | ---: | ---: | :---: | ---: | ---: |
| `METR-LA` | `10.000` | Exact KNN (`fp64`) | `1,000` | `100%` | `0,117 / 0,130` | `0,000` | `0,46` |
| | | Spark LSH (`ann` / `join`) | `0,953 / 0,956` | `82,2%` | `110,4 / 19,7` | `0,25` | `7,25` |
| | | **FAISS HNSW** (`M=32, ef=64`) | **`1,000`** | **`7,19%`** | **`0,059 / 0,071`** | `0,13` | `3,05` |
| `METR-LA` | `523.699` | Exact KNN (`fp64`) | `1,000` | `100%` | `1,523 / 1,688` | `0,008` | `24,0` |
| | | Spark LSH (`ann` / `join`) | `0,987 / 0,955` | `82,0%` | `281,4 / 987,5` | `6,83` | `379,6` |
| | | **FAISS HNSW** (`M=32, ef=64`) | **`0,998`** | **`0,27%`** | **`0,126 / 0,153`** | `8,08` | `159,9` |
| `PEMS-BAY` | `1.410.754` | Exact KNN (`fp64`) | `1,000` | `100%` | `5,186 / 5,418` | `0,089` | `64,6` |
| | | Spark LSH (`ann` / `join`) | `1,000 / skipped` | `90,0%` | `488,2 / OOM` | `2,02` | `1.022,6` |
| | | **FAISS HNSW** (`M=32, ef=64`) | **`0,981`** | **`0,10%`** | **`0,148 / 0,186`** | `28,63` | `430,7` |

**Phân tích kỹ thuật & độ nhạy siêu tham số:**
* **Khắc phục triệt tiêu số học `float32`:** *Ground truth* `float64`, `center()` trừ tâm $\boldsymbol{\mu}$ và `refine_fp64(x4)` xử lý dứt điểm giới hạn `0,97–0,995` của `IndexFlatL2`.
* **Giới hạn Spark BRP-LSH:** Do thiếu khuếch đại AND ($K=1$) trên $d=12$, tỷ lệ ứng viên bất biến theo $N$ (`65–97%`), trễ truy vấn đơn bị chi phối bởi job Spark (`281–488 ms`), `approxSimilarityJoin` OOM ở `1,41M` trên `4g`, và bộ nhớ `DenseVector` đạt `1.022,6 MiB`.
* **Độ nhạy `M` và `efSearch` của HNSW:** Trên `PEMS-BAY 1,41M`, `M=16` bị kẹt tối đa ở `0,948` (`efSearch=128`, `0,148 ms`), trong khi `M=32` đạt `0,954 → 0,975 → 0,981 → 0,992` (từ `0,079 ms` đến `0,252 ms`), dung lượng `430,7 MiB` khớp sát công thức $N(4d + 8M)$ cộng ~5,3% tầng trên.

### 3.4.2. Thực nghiệm chính thức Tuần 7 quy mô $6{,}28\text{M} \to 16{,}92\text{M}$ vector (`[K7]`)

> **Trạng thái:** Mục (a)–(c) có kết quả dữ liệu thô với trung vị 3 lần lặp (`03–04/12/2026`, số liệu trong [knn_lsh_faiss_results.csv](../03_benchmarks_similarity/knn_lsh_faiss_results.csv)); PR #11 đã merge. Kết quả này không bao gồm benchmark Spark LSH quy mô stride=1 đầy đủ. Mục (d) có đối chứng ghép cặp 10K (`06/12`) và đối chứng Exact KNN/FAISS HNSW quy mô lớn trên Parquet sạch (`09–10/12`). Cổng A về dữ liệu và cửa sổ K7 đã được Trung xác nhận ngày 11/12; phép ghép cặp 10K giữ nguồn cục bộ và không được chạy lại trong lượt xác nhận này.

**(a) Thiết lập thực nghiệm.** Mẻ đo chính thức dùng lại [benchmark_knn_lsh_faiss.py](../03_benchmarks_similarity/benchmark_knn_lsh_faiss.py) với $\text{stride}=1$: mỗi cảm biến sinh một cửa sổ $w=12$ mốc (60 phút) tại *mọi* mốc 5 phút, thay vì cửa sổ không chồng lấn như §3.4.1. Quy mô vì vậy tăng $12\times$, đạt đúng yêu cầu "hàng triệu vector" của đề cương:

| Tập dữ liệu | Cửa sổ hợp lệ | Tập chỉ mục $N$ (`all`) | Các mốc $N$ đo | Truy vấn |
| :--- | ---: | ---: | :--- | ---: |
| `METR-LA` | `6.275.355` | `6.275.155` | `1.000.000`, `all` | `200` |
| `PEMS-BAY` | `16.924.298` | `16.924.098` | `1.000.000`, `5.000.000`, `all` | `200` |

Các thiết lập còn lại giữ nguyên §3.4.1 để kết quả so sánh được: $k=10$, `200` truy vấn rút ngẫu nhiên (`seed=11`) và loại khỏi tập chỉ mục, *ground truth* `float64`, dung sai $\varepsilon = 10^{-3}$, Exact KNN dùng `IndexFlatL2 + refine_fp64(x4)`. Ba điểm khác biệt:

* **Bỏ Spark LSH ở quy mô triệu vector (`--skip-lsh`).** Mỗi truy vấn `approxNearestNeighbors` là một Spark job quét toàn bộ tập đã băm, và tỷ lệ ứng viên của BRP-LSH bất biến theo $N$ (§3.4.1). Ở $N = 16{,}9\text{M}$, một truy vấn đơn ước tính tốn hàng giây, không còn ý nghĩa đối chứng với HNSW ở mức dưới mili-giây. Spark LSH được tinh chỉnh riêng ở mục (c).
* **FAISS HNSW `M=32`, quét `efConstruction` ∈ {`40`, `100`, `200`}** và `efSearch` ∈ {`16`, `32`, `64`, `128`}. `M=16` bị loại vì đã kẹt ở Recall@10 `0,948` từ mốc `1,41M` (§3.4.1).
* **Lặp 3 lần, báo cáo trung vị.** Mỗi lần lặp là một tiến trình mới (`run_id` riêng trong CSV). Đỉnh RSS của toàn tiến trình (Spark driver `2g` + bộ nhớ Python + FAISS) đo bằng `/usr/bin/time -v`.

Hạ tầng: lab VM Ubuntu 24.04, 6 vCPU, `15 GiB` RAM, Spark `local[*]` với cấu hình `build_tuned_spark` của `[K4]` (48 shuffle partitions, AQE, Kryo). Trước mẻ đo, smoke-test `10.000` vector được chạy lại với cấu hình này và cho Recall@10 cùng tỷ lệ ứng viên trùng khớp lượt `25/11` (cùng `seed`), xác nhận việc tinh chỉnh Spark không làm thay đổi tính đúng của kết quả.

**(b) Kết quả FAISS HNSW và Exact KNN ở quy mô đầy đủ.**

Trung vị 3 lần lặp (`efConstruction=40`, `efSearch=64`; riêng `Exact KNN` ở mốc `all` là trung vị 9 lần lặp qua 3 mẻ `efConstruction`, khớp với [Hình 3.7](../03_benchmarks_similarity/figures/knn_lsh_faiss_recall_latency.png)):

| Tập dữ liệu | $N$ | Phương pháp | Recall@10 | Ứng viên | Trễ TB / p95 (ms) | Build (s) | Index (MiB) |
| :--- | ---: | :--- | ---: | ---: | :---: | ---: | ---: |
| `METR-LA` | `1.000.000` | Exact KNN (`fp64`) | `1,0000` | `100%` | `3,389 / 3,739` | `0,06` | `45,8` |
| | | FAISS HNSW (`M=32, ef=64`) | `0,9990` | `0,15%` | `0,142 / 0,169` | `20,0` | `305,3` |
| `METR-LA` | `6.275.155` | Exact KNN (`fp64`) | `1,0000` | `100%` | `23,002 / 24,906` | `0,39` | `287,3` |
| | | **FAISS HNSW** (`M=32, ef=64`) | **`0,9965`** | **`0,028%`** | **`0,204 / 0,235`** | `183,7` | `1.915,9` |
| `PEMS-BAY` | `1.000.000` | Exact KNN (`fp64`) | `1,0000` | `100%` | `3,427 / 3,722` | `0,06` | `45,8` |
| | | FAISS HNSW (`M=32, ef=64`) | `0,9975` | `0,14%` | `0,137 / 0,170` | `19,4` | `305,3` |
| `PEMS-BAY` | `5.000.000` | Exact KNN (`fp64`) | `1,0000` | `100%` | `18,325 / 20,268` | `0,31` | `228,9` |
| | | FAISS HNSW (`M=32, ef=64`) | `0,9985` | `0,031%` | `0,181 / 0,220` | `135,0` | `1.526,6` |
| `PEMS-BAY` | `16.924.098` | Exact KNN (`fp64`) | `1,0000` | `100%` | `81,670 / 83,330` | `1,06` | `774,7` |
| | | **FAISS HNSW** (`M=32, ef=64`) | **`0,9740`** | **`0,0097%`** | **`0,516 / 0,628`** | `770,1` | `5.166,9` |

So sánh `efConstruction` ở mốc `all` (`efSearch=64`):

| Tập dữ liệu | $N$ | `efConstruction` | Recall@10 | Trễ TB / p95 (ms) | Build (s) |
| :--- | ---: | ---: | ---: | :---: | ---: |
| `METR-LA` | `6.275.155` | `40` | `0,9965` | `0,204 / 0,235` | `183,7` |
| | | `100` | `0,9965` | `0,158 / 0,193` | `283,9` |
| | | `200` | **`0,9995`** | `0,173 / 0,210` | `533,6` |
| `PEMS-BAY` | `16.924.098` | `40` | `0,9740` | `0,516 / 0,628` | `770,1` |
| | | `100` | `0,9620` | `0,366 / 0,460` | `1.253,2` |
| | | `200` | `0,9685` | `0,406 / 0,500` | `2.513,7` |

Đường cong đầy đủ theo `efSearch` cho từng `efConstruction` ở [Hình 3.7](../03_benchmarks_similarity/figures/knn_lsh_faiss_recall_latency.png), sinh bằng [plot_recall_latency.py](../03_benchmarks_similarity/plot_recall_latency.py) (trung vị 3 lần lặp, thanh ngang là khoảng min–max độ trễ).

* **Độ ổn định giữa các lần lặp.** Recall@10 trùng khớp tuyệt đối ở cả 3 lần lặp (thứ tự thêm vector và tập truy vấn cố định); độ trễ trung bình dao động tối đa `14%` giữa lần nhanh nhất và chậm nhất (`PEMS-BAY 5M`, `efSearch=16`, mức dưới `0,1 ms` nên nhạy với nhiễu hệ thống), thời gian dựng chỉ mục dao động tối đa `5%`.
* **Kiểm chứng mô hình bộ nhớ HNSW.** Chỉ mục `M=32` chiếm đúng `320` byte/vector ở cả ba quy mô đo: `1.915,9 MiB` với `6.275.155` vector `METR-LA`, `1.526,6 MiB` với `5M` và `5.166,9 MiB` với `16.924.098` vector `PEMS-BAY`. Con số này khớp số đo ở `1,41M` (§3.4.1) và công thức tầng 0 $N(4d + 8M) = 304$ byte/vector cộng ~5,3% các tầng trên, xác nhận bộ nhớ HNSW tăng tuyến tính theo $N$.
* **Đỉnh RSS thực đo.** Đỉnh RSS của cả cây tiến trình (Python + JVM driver `2g`) lúc dựng HNSW là `5.674 MiB` ở `METR-LA 6,28M` và **`10.481 MiB` (≈ `11,0 GB`) ở `PEMS-BAY 16,92M`**, nằm trong dự toán `10,5–11,5 GB` của [Hướng dẫn tối ưu Spark và lát cắt.md](../02_pyspark_gigo/Hướng%20dẫn%20tối%20ưu%20Spark%20và%20lát%20cắt.md) §5.3 và vừa với VM `15 GiB`. Lượt chạy đầu tiên ở `16,92M` từng bị OOM killer dừng ở `13,7 GB` riêng phía Python, do hàm đo kích thước chỉ mục khi đó tuần tự hóa cả chỉ mục vào RAM (thêm `5,4 GB`); hàm này đã được sửa trong PR #11 sang ghi file tạm và tiếp tục tối ưu sang `PyCallbackIOWriter` đếm byte trực tiếp không tạo bản sao RAM hay ghi đĩa tạm (`08/12`), cho cùng giá trị `index_mb`.
* **Độ trễ theo quy mô.** Từ `1M` lên `16,92M` vector `PEMS-BAY` ($N$ tăng $16{,}9\times$), độ trễ Exact KNN tăng $23{,}8\times$ (`3,43 → 81,67 ms`), đúng bản chất vét cạn $\mathcal{O}(N)$; trong khi HNSW (`efSearch=64`) chỉ tăng $3{,}8\times$ (`0,137 → 0,516 ms`). Ở mốc `all`, HNSW nhanh hơn Exact KNN **$113\times$ trên `METR-LA`** và **$158\times$ trên `PEMS-BAY`**, trong khi chỉ phải tính khoảng cách với `0,028%` và `0,0097%` tập chỉ mục. Cái giá nằm ở bước dựng chỉ mục: `770 s` cho `16,92M` vector, tăng $39{,}6\times$ so với mốc `1M` (nhanh hơn tuyến tính), so với `1,06 s` của `IndexFlatL2`.
* **Recall giảm khi $N$ tăng với `efConstruction=40`.** Trên `PEMS-BAY`, Recall@10 ở `efSearch=16` giữ quanh `0,97` tới mốc `5M` (`0,9765 → 0,9725`) rồi rơi xuống `0,929` ở `16,92M`; ở `efSearch=64` là `0,9975 → 0,9985 → 0,9740`. Để đạt lại Recall@10 `0,992` ở `16,92M` phải tăng `efSearch` lên `128` (`0,914 ms`, vẫn nhanh hơn Exact KNN $89\times$). `METR-LA` suy giảm nhẹ hơn (`efSearch=16`: `0,9745 → 0,9630`) vì quy mô chỉ bằng ~37% `PEMS-BAY`. Đây là lý do quét thêm `efConstruction` lớn hơn.
* **Ảnh hưởng của `efConstruction`: phải so trên đường cong, không so theo `efSearch`.** Ở cùng một `efSearch`, đồ thị dựng với `efConstruction` lớn hơn cho Recall@10 *thấp hơn* nhưng độ trễ cũng thấp hơn (vd `PEMS-BAY`, `efSearch=16`: `0,929 → 0,892 → 0,911`). Nguyên nhân là tìm kiếm trên đồ thị chất lượng cao hội tụ sớm hơn: số phép tính khoảng cách mỗi truy vấn giảm `19–25%` với `efConstruction=100` và `13–17%` với `200` so với `40`, ở cả hai tập dữ liệu. Vì vậy `efSearch` không còn là thước đo chung giữa các đồ thị, và so sánh đúng là Recall@10 ở cùng độ trễ, tức đường cong ở [Hình 3.7](../03_benchmarks_similarity/figures/knn_lsh_faiss_recall_latency.png).
* **Trên `METR-LA` (`6,28M`), `efConstruction` lớn có lợi ở vùng recall cao.** Để đạt Recall@10 $\ge 0{,}999$, đồ thị `efConstruction=200` chỉ cần `efSearch=64` (`0,173 ms`), trong khi `efConstruction=40` cần `efSearch=128` (`0,350 ms`): độ trễ giảm một nửa, đổi lại thời gian dựng chỉ mục tăng $2{,}9\times$ (`184 → 534 s`). Ở vùng recall thấp hơn (`< 0,99`), ba đường cong gần như trùng nhau.
* **Trên `PEMS-BAY` (`16,92M`), tăng `efConstruction` không đáng chi phí.** Ba đường cong gần như chồng lên nhau; ở cùng độ trễ, chênh lệch Recall@10 chỉ khoảng nửa điểm phần trăm (vd quanh `0,67 ms`: `efConstruction=100` đạt `0,9875`, nội suy từ `efConstruction=40` khoảng `0,982`), trong khi thời gian dựng tăng $1{,}6\times$ (`100`) và $3{,}3\times$ (`200`, `42` phút). Recall@10 cao nhất đo được vẫn thuộc về `efConstruction=40` với `efSearch=128` (`0,992`, `0,914 ms`). Như vậy ở quy mô `16,92M`, giới hạn recall không nằm ở `efConstruction`; đòn bẩy còn lại là `efSearch` lớn hơn hoặc `M` lớn hơn. `M=64` chưa được đo: theo công thức $N(4d + 8M)$, riêng tầng 0 đã cần ~`9,5 GB`, vượt ngân sách RAM của VM khi chạy cùng Spark driver.
* **Khuyến nghị cấu hình.** `efConstruction=40` là lựa chọn mặc định hợp lý cho quy mô hàng chục triệu vector trên một máy (dựng nhanh nhất, recall cao nhất khi tăng `efSearch`); `efConstruction=200` chỉ đáng dùng khi tập nhỏ hơn (cỡ vài triệu vector) và yêu cầu recall $\ge 0{,}999$ ở độ trễ thấp.

**(c) Tinh chỉnh Spark BRP-LSH (`stride = 12`).** Ở §3.4.1, tỷ lệ ứng viên của BRP-LSH không xuống dưới `65%`, nên Spark LSH gần như vét cạn mà vẫn mất recall. Mục này quét `bucketLength` $r$ ∈ {`0,25`, `0,5`, `1`} cùng số bảng băm $L$ ∈ {`16`, `32`} trên đúng các tập §3.4.1 (`10.000`, `100.000`, `all`), lặp 3 lần. Mục tiêu là tìm cấu hình có tỷ lệ ứng viên $< 50\%$ mà Recall@10 vẫn chấp nhận được. Driver được nâng lên `8g` để đo `approxSimilarityJoin` ở `PEMS-BAY 1,41M`, mốc đã OOM với `4g` trong lượt sơ bộ.

Trung vị 3 lần lặp ở mốc `all` (Recall@10 của `ann` đo trên `30` truy vấn đầu, của `join` trên đủ `200` truy vấn):

| Tập dữ liệu | $N$ | $r$ | $L$ | Recall@10 (`ann` / `join`) | Ứng viên | Trễ TB `ann` / `join` (ms) | Index (MiB) |
| :--- | ---: | ---: | ---: | :---: | ---: | :---: | ---: |
| `METR-LA` | `523.699` | `0,25` | `16` | `0,683 / 0,700` | **`26,5%`** | `341 / 424` | `667,3` |
| | | `0,25` | `32` | `0,827 / 0,836` | **`38,2%`** | `561 / 1.453` | `1.242,7` |
| | | `0,5` | `16` | `0,843 / 0,848` | **`43,7%`** | `316 / 673` | `667,3` |
| | | `0,5` | `32` | `0,927 / 0,922` | `57,4%` | `555 / 1.901` | `1.242,7` |
| | | `1` | `16` | `0,930 / 0,924` | `63,7%` | `327 / 994` | `667,3` |
| | | `1` | `32` | `0,987 / 0,957` | `75,6%` | `565 / 2.272` | `1.242,7` |
| `PEMS-BAY` | `1.410.754` | `0,25` | `16` | `0,887 / —` | **`44,1%`** | `773 / —` | `1.797,6` |
| | | `0,25` | `32` | `0,950 / —` | `57,0%` | `1.441 / —` | `3.347,7` |
| | | `0,5` | `16` | `0,973 / —` | `63,6%` | `773 / —` | `1.797,6` |
| | | `0,5` | `32` | `1,000 / —` | `74,8%` | `1.438 / —` | `3.347,7` |
| | | `1` | `16` | `0,993 / —` | `79,3%` | `785 / —` | `1.797,6` |
| | | `1` | `32` | `1,000 / —` | `87,2%` | `1.452 / —` | `3.347,7` |

* **Không có cấu hình nào vừa lọc được hơn nửa tập dữ liệu vừa giữ Recall@10 $\ge 0{,}9$.** Bốn cấu hình có tỷ lệ ứng viên $< 50\%$ (in đậm) chỉ đạt Recall@10 `0,68–0,85` trên `METR-LA` và `0,887` trên `PEMS-BAY`. Muốn vượt `0,9`, tỷ lệ ứng viên phải lên `57%` trở lên. Đây là giới hạn của BRP-LSH với khuếch đại OR thuần ($K = 1$ hàm băm mỗi bảng) trên dữ liệu $d = 12$ chiều có các vector rất gần nhau (§2.4): thu hẹp bucket ($r$ nhỏ) giảm xác suất đụng độ của cả cặp gần lẫn cặp xa với tỷ lệ gần như nhau, nên không tách được hai nhóm.
* **Tăng $L$ và giảm $r$ cải thiện đánh đổi một chút so với lượt sơ bộ.** Ở cùng Recall@10 `0,987` trên `METR-LA 524K`, cấu hình $r=1, L=32$ cần `75,6%` ứng viên so với `82,0%` của $r=4, L=8$ (§3.4.1); trên `PEMS-BAY 1,41M`, $r=0{,}5, L=32$ đạt Recall@10 `1,000` với `74,8%` ứng viên so với `0,997` và `81,6%` của $r=2, L=8$. Tỷ lệ ứng viên của từng cấu hình gần như không đổi theo $N$ (vd $r=0{,}25, L=16$ trên `METR-LA`: `26,6% → 26,4% → 26,5%` từ `10K` đến `524K`), khớp với phân tích ở §3.4.1.
* **Cái giá là độ trễ và bộ nhớ tăng theo $L$.** Mỗi truy vấn `approxNearestNeighbors` quét toàn bộ tập đã băm, nên độ trễ gần như tỷ lệ với $L$: `~320–340 ms` với $L=16$ và `~555–565 ms` với $L=32$ trên `METR-LA 524K`; `~775 ms` và `~1.440 ms` trên `PEMS-BAY 1,41M`. Bộ nhớ chỉ mục (bảng đã băm được cache) lên tới `3.347,7 MiB` với $L=32$ ở `1,41M`, gấp `7,8` lần HNSW `M=32` cùng quy mô (`430,7 MiB`, §3.4.1). So với HNSW ở `1,41M` (`0,148 ms`, Recall@10 `0,981`), cấu hình LSH nhanh nhất có Recall@10 $\ge 0{,}97$ ($r=0{,}5, L=16$, `773 ms`) chậm hơn khoảng $5.000\times$.
* **Join theo lô không mở rộng được quá `~500K` vector trên một máy.** Trên `METR-LA 524K`, `approxSimilarityJoin` còn *chậm hơn* truy vấn từng vector (`424–2.272 ms` mỗi truy vấn so với `316–565 ms`), vì số cặp ứng viên phải sinh ra tăng theo $N \times Q \times$ tỷ lệ ứng viên. Trên `PEMS-BAY 1,41M` với driver `8g`, lượt chạy đầu cho thấy hai cấu hình $L=16$ ($r = 0{,}25$ và $0{,}5$) chạy xong, nhưng $r=0{,}25, L=32$ làm đầy `27 GB` đĩa trống bằng dữ liệu shuffle sau `314 s` và $r=0{,}5, L=32$ hết heap JVM sau `282 s`, kéo theo sập driver (số liệu của các cấu hình đã xong trong lượt đó bị mất). Các lần lặp chính thức vì vậy bỏ qua join ở mốc này (`status = skipped`).

**(d) Đối chứng trước và sau làm sạch GIGO.** *`[Đối chứng ghép cặp 10K cục bộ 06/12; đối chứng [K7] quy mô lớn trên tập sạch 09–10/12; Cổng A dữ liệu/cửa sổ đã xác nhận 11/12]`* Kiểm toán nguồn gốc khoảng thiếu (`06/12`) xác nhận lưới sạch đã có chỗ hở nên bộ vector hóa buộc phải lọc khoảng nhảy bằng `end_ts - start_ts = 55 phút` (kể cả khoảng DST của `PEMS-BAY`). Ở bước thăm dò ghép cặp `10.000` cửa sổ chỉ mục + `50` truy vấn chung khóa `(sensor_id, start_ts, end_ts)` trên `METR-LA` (`stride = 12`, `seed = 11`, [bao_cao_bo_sung_week4.md](../data/interim/audit_week4/bao_cao_bo_sung_week4.md)): khi áp dụng quy tắc K3 mặc định (loại cửa sổ raw chứa `0.0`), `0/10.050` vector đổi giá trị (`100%` trùng tập top-10); khi thăm dò giữ `0.0` ở raw, có `247/10.050` cửa sổ chỉ mục thay đổi và `10/50` truy vấn đổi tập top-10 (tỷ lệ trùng trung bình `97,8%`). Đây là phép so sánh duy nhất dùng cùng tập truy vấn giữa raw và sạch.

*Đối chứng quy mô lớn (`09–10/12/2026`).* Mẻ này chạy lại đúng cấu hình mục (a): `stride = 1`, `--skip-lsh`, HNSW `M = 32`, `efConstruction = 40`, `efSearch` ∈ {16, 32, 64, 128}, `k = 10`, `200` truy vấn, `seed = 11` và `3` lần lặp. Đầu vào là `metr_la_cleaned.parquet` và `pems_bay_cleaned.parquet`. Kết quả gồm 6 `run_id` từ `20261209T160003Z` đến `20261209T171253Z`, tổng cộng 75 dòng `status = ok` trong [knn_lsh_faiss_results.csv](../03_benchmarks_similarity/knn_lsh_faiss_results.csv). Bảng dưới so trung vị 3 lần lặp ở mốc `all`. Cột raw của HNSW lấy 3 lần lặp `efConstruction = 40` ngày `03/12`; Exact KNN trong bảng raw–clean cũng lấy 3 lần đo từ cùng cohort để cân bằng số lần lặp. Riêng mục (b) và dashboard gộp Exact KNN qua cả 3 cohort `efConstruction` (9 lần), vì tham số này không ảnh hưởng đến Exact KNN; trung vị tương ứng là `23,002 ms` và `81,670 ms`. Hai cách tổng hợp phục vụ hai mục đích khác nhau, không phải sai lệch số liệu.

| Tập dữ liệu | Cửa sổ hợp lệ (raw → sạch) | Phương pháp | Recall@10 (raw → sạch) | Độ trễ TB, ms (raw → sạch) |
| :--- | :--- | :--- | :---: | :---: |
| `METR-LA` | `6.275.355 → 6.426.241` | Exact KNN | `1,000 → 1,000` | `23,011 → 24,192` |
| | | HNSW `efSearch=16` | `0,963 → 0,968` | `0,089 → 0,090` |
| | | HNSW `efSearch=32` | `0,993 → 0,991` | `0,115 → 0,130` |
| | | HNSW `efSearch=64` | `0,997 → 0,998` | `0,204 → 0,213` |
| | | HNSW `efSearch=128` | `1,000 → 1,000` | `0,350 → 0,368` |
| `PEMS-BAY` | `16.924.298 → 16.929.304` | Exact KNN | `1,000 → 1,000` | `81,698 → 84,452` |
| | | HNSW `efSearch=16` | `0,929 → 0,942` | `0,207 → 0,178` |
| | | HNSW `efSearch=32` | `0,962 → 0,974` | `0,286 → 0,277` |
| | | HNSW `efSearch=64` | `0,974 → 0,990` | `0,516 → 0,490` |
| | | HNSW `efSearch=128` | `0,992 → 0,991` | `0,914 → 0,873` |

* **Làm sạch không thay đổi bức tranh đánh đổi của HNSW.** Toàn bộ bảng trên thống nhất quy ước làm tròn nửa lên (half-up) 3 chữ số thập phân. Xét cả ba mốc `1M`, `5M` và `all`, Recall@10 của từng `efSearch` lệch trong khoảng `−1,3` đến `+1,6` điểm phần trăm. Độ trễ trung bình lệch từ `−14,0%` đến `+12,5%` ở mốc `all`, và tới `+14,1%` ở mốc `1M`/`5M`. Cả hai chỉ số đều lệch theo hai chiều, không nghiêng hẳn về phía nào. Thời gian dựng và dung lượng chỉ mục chỉ tăng theo $N$: `183,7 → 200,9 s` và `1.915,9 → 1.961,9 MiB` trên `METR-LA` (đỉnh RSS trung vị `5.722 MiB`, tối đa `5.758 MiB`); `770,1 → 791,6 s` và `5.166,9 → 5.168,4 MiB` trên `PEMS-BAY` (đỉnh RSS trung vị `10.412 MiB`, tối đa `10.511 MiB`). Exact KNN vẫn đạt Recall@10 `1,000` ở mọi mốc. Các mốc `1M` (cả hai tập) và `5M` (`PEMS-BAY`) cho kết quả cùng xu hướng và có sẵn trong CSV.
* **Tập sạch có nhiều cửa sổ hợp lệ hơn tập raw:** `+150.886` trên `METR-LA` và `+5.006` trên `PEMS-BAY`. Mọi cửa sổ vẫn phải thỏa `end_ts - start_ts = 55 phút`, nên không có cửa sổ nào bắc qua khoảng thiếu hay giờ chuyển DST `12/03/2017`. Kiểm toán trực tiếp quy tắc tạo cửa sổ trên 4 bộ Parquet (`11/12/2026`) giải thích khớp tuyệt đối (sai số = `0`) cho cả hai tập:
  * *`METR-LA`:* Bản raw có `7.092.027` cửa sổ đủ nhịp 55 phút, nhưng `816.672` cửa sổ bị loại vì chứa `0.0` (`→ 6.275.355`). Sau GIGO, xóa `551.048` dòng `0.0` không khôi phục được làm mất `665.786` cửa sổ (`→ 6.426.241`), còn `24.254` dòng `0.0` ngắn (≤ 3 bước) được nội suy phục hồi đúng `816.672 − 665.786 = +150.886` cửa sổ.
  * *`PEMS-BAY`:* Bản raw có `16.930.550` cửa sổ đủ nhịp 55 phút (đã loại `3.575` cửa sổ qua khoảng DST), trong đó `6.252` cửa sổ bị loại vì chứa `0.0` (`521 × 12` do toàn bộ `521` điểm `0.0` tách rời nhau → `16.924.298`). Theo kiểm toán nguồn gốc gap (`06/12`, [bao_cao_bo_sung_week4.md](../data/interim/audit_week4/bao_cao_bo_sung_week4.md)), GIGO nội suy toàn bộ `521` điểm `0.0` (phục hồi đủ `+6.252` cửa sổ) và chỉ xóa `521` dòng `> 80 mph` nằm theo cụm dài (làm mất `1.246` cửa sổ), cho hiệu ròng `+6.252 − 1.246 = +5.006` (`→ 16.929.304`). Trung đã xác nhận chéo kết quả kiểm toán này tại Cổng A ngày 11/12 bằng verify_gate_a.py; bằng chứng theo từng cảm biến và SHA-256 đã lưu trên repo (xem liên kết ở đầu chương).
* **Giới hạn của phép so sánh:**
  1. Tập truy vấn raw và sạch được bốc ngẫu nhiên riêng trên từng tập (cùng `seed = 11`, `200` truy vấn), nên không trùng nhau. Chênh lệch Recall@10 vì vậy chủ yếu phản ánh khác biệt mẫu truy vấn, không phải tác động của làm sạch. Phép so sánh cùng truy vấn là đối chứng ghép cặp 10K ở trên.
  2. Hai mẻ đo chạy cách nhau 6 ngày (`03/12` và `09/12`) trên cùng VM, nên chênh lệch độ trễ vài phần trăm không được diễn giải.
  3. Spark LSH không được chạy ở `stride = 1` (`--skip-lsh`), giống mẻ raw.

### 3.4.3. Thí nghiệm đối chứng mở rộng: FAISS IVF-Flat, IVF-PQ, đồ thị `+graph 24D` và `calib=True` (`stride = 12`)
Ba lượt thí nghiệm mở rộng (`20261219T045737Z`, `20261219T051549Z`, `20261219T052335Z` trong `knn_lsh_faiss_results.csv`, máy `x86_64/AMD64`, 16 CPU, `15,69 GB` RAM) chạy trên dữ liệu sạch GIGO ở `stride = 12` với `split_mode = temporal`, `--calib-queries 50` (không rò rỉ ngưỡng oracle) và tính `Recall@10` của `FAISS IVF-PQ` trên khoảng cách Euclid thật `float64` (tách bạch với bảng chính `stride = 1`):
* **12D (`METR-LA 473.368` / `PEMS-BAY 1.241.754`):** `FAISS IVF-Flat (nprobe=16)` đạt `Recall@10 = 0,9935 / 0,9970` (`0,121 / 0,268 ms`) với chỉ mục chỉ **`25,32 / 66,38 MiB`** (gọn hơn HNSW `M=32` `5,7×`). `FAISS IVF-PQ (M=4, nbits=8)` nén chỉ mục cực gọn còn **`5,47 / 14,28 MiB`** (`26,5×` nhỏ hơn HNSW), nhưng sai số lượng tử hóa chặn `Recall@10` quanh `0,6135 / 0,5950`. `spark_lsh_join (calib=True)` đạt `Recall@10 = 0,9230` (`758,3 ms`) trên METR-LA 473K và bỏ qua có kiểm soát (`n_base > 600K`) trên PEMS-BAY.
* **`+graph 24D` (ghép 12 chiều trung bình trọng số lân cận từ `adj_mx.pkl` / `adj_mx_bay.pkl`):** `FAISS HNSW (M=32, efS=64)` đạt `Recall@10 = 0,9925 / 0,9950` (`0,110 / 0,130 ms`, chỉ tăng ~15% RAM lên `166,18 / 435,98 MiB`); `IVF-Flat (nprobe=16)` đạt `0,9925 / 0,9970` (`47,02 / 123,27 MiB`); `IVF-PQ (M=4)` nén còn `5,51 / 14,35 MiB` với `Recall@10 = 0,3815 / 0,3750`; `spark_lsh_join (calib=True)` đạt `0,8820` (`1.357,2 ms`) trên METR-LA 24D.

---

## 3.5. KỊCH BẢN 4: CASE STUDY TP.HCM (HÀNG XANH + OPEN-METEO) VÀ WEB DASHBOARD

### 3.5.1. Kiểm chứng GIS 15 tiêu chí và rà soát thực địa đồ thị Hàng Xanh (`[D2]`, `[H9]`)
* **Đồ thị Hàng Xanh (`[D2]`, `[H9]`):** Đạt **19/20 tiêu chí `PASS` tổng hợp (14/15 Hàng Xanh + 5/5 METR-LA), 0 `FAIL`**, 1 `WARN` duy nhất tại nút biên `HX_20` (`1.117,4 m` trục Xô Viết Nghệ Tĩnh hướng Thị Nghè) được giữ lại để bảo toàn liên thông hành lang Nam; sai lệch tâm UTM 48N – Haversine tối đa `4,9 m`. Toàn bộ `9` cung một chiều (`E_05, E_08, E_13, E_19, E_21, E_27, E_31, E_35, E_36`) và `14` cặp hai chiều (`28` cung) khớp tổ chức giao thông thực tế ([hang_xanh_field_verification.md](../04_hcm_dashboard/hang_xanh_field_verification.md)).

### 3.5.2. Phân tích bối cảnh khí tượng Open-Meteo và nguyên tắc đồng bộ OLS
* **Khí tượng `Open-Meteo` (`90` ngày, `2.160` giờ `16/08–13/11/2026`):** Ghi nhận **`898/2.160` giờ có mưa (`41,6%`)**, **`88/90` ngày có mưa** (tổng `696,5 mm`, ngày cao nhất `41,6 mm` ngày `22/09/2026`), cường độ giờ cực đại `10,4 mm/h` (`18/08 11:00`). Trong `111` giờ mưa vừa–lớn ($\ge 2{,}0\text{ mm/h}$), tần suất tập trung đậm vào khung tan tầm **`13:00–17:00`** (16h: `18` lần, 17h: `11` lần). Nhiệt độ TB `27,81°C` (`24,2–34,7°C`), ẩm TB `82,51%`, gió TB `7,37 km/h`. Tuân thủ Mục 2.5.2, dữ liệu chỉ đóng vai trò bối cảnh GIS và **không chạy hồi quy OLS chéo vùng**.

### 3.5.3. Ứng dụng Web Dashboard Streamlit (`[D4]`, `[D6]` — `PR #8`, `PR #10`)
Ứng dụng đa trang [04_hcm_dashboard/app.py](../04_hcm_dashboard/app.py) đã hoàn thiện **4 trang tương tác** đọc trực tiếp CSV/HTML đã nghiệm thu: (1) *Tổng quan pipeline* (`views/overview.py`, sơ đồ Graphviz nối trực tiếp LSH/ANN và bối cảnh thời tiết); (2) *GIS Hàng Xanh, METR-LA & thời tiết* (`views/gis.py`), tích hợp bản đồ Folium kèm tab **Bối cảnh thời tiết Open-Meteo** (`[D6]`: lượng mưa theo ngày, số giờ mưa `≥ 2,0 mm/h` theo giờ trong ngày và bản đồ đối chiếu vị trí ô lưới cách tâm Hàng Xanh `1.151 m`); (3) *Benchmark Explorer* (`views/benchmark.py`, hỗ trợ Dark Mode, hiển thị `mem_limit`, tự làm mới cache theo `mtime`); và (4) *LSH/ANN Explorer* (`views/similarity.py`, `[D6]`: vẽ đường cong đánh đổi `Recall@10` – độ trễ, scaling cấu hình đại diện, xử lý lặp trung vị và tự động nhận lần chạy chính thức `[K7]` khi cập nhật `knn_lsh_faiss_results.csv`).

Theo [biên bản ngày 14/12](../04_hcm_dashboard/nghiem_thu_dashboard.md) và đợt cập nhật ảnh chụp ngày 19/12/2026 trong môi trường có Internet, 24 mục đã được kiểm tra và 9 ảnh chụp giao diện (bao gồm đầy đủ lớp nền bản đồ OpenStreetMap cho Hàng Xanh, METR-LA và bối cảnh thời tiết cùng màn hình mở rộng 6 phương pháp `+graph 24D`) đã được lưu tại `04_hcm_dashboard/nghiem_thu_anh/`. Mục L5 là `PASS*`: khi đối chiếu Bảng 3.13, 18/20 ô khớp trực tiếp; hai ô Exact KNN raw khác do Dashboard lấy trung vị 9 lần đo, còn bảng đối chứng lấy 3 lần cùng mẻ `efConstruction=40`.

---

## 3.6. ĐÁNH GIÁ ƯU NHƯỢC ĐIỂM VÀ KHẢ NĂNG MỞ RỘNG

* **Ưu điểm:** Tính tái lập cao (Data Contract 6 cột, đo tài nguyên cô lập `psutil`, khắc phục `float32` bằng `refine_fp64`, giải pháp Parquet trung gian cho `windows_to_numpy()`), minh bạch phương pháp luận (tách bạch California và TP.HCM).
* **Hạn chế:** Cụm Spark chạy `local[*]` nên chưa đo chi phí mạng cụm đa máy; Spark BRP-LSH thiếu khuếch đại AND trên 12 chiều; chưa có dữ liệu tốc độ thực địa 24/7 cùng kỳ tại Hàng Xanh để chạy OLS.
* **Mở rộng:** Sẵn sàng chuyển sang cụm YARN/EMR nhiều node, kết nối luồng Kafka + Structured Streaming và tích hợp dữ liệu Camera AI TP.HCM lên 37 cạnh đồ thị Hàng Xanh.
