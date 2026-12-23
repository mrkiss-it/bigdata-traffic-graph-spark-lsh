 

# Đánh giá tình trạng đồ án

**Nhóm:** Nhóm 11 — Phân tích dữ liệu lớn
**Ngày đánh giá:** 13/12/2026

> **Tệp lưu trữ.** Nội dung phản ánh tình trạng ngày `13/12/2026` (kể cả số `28/28` test). Số hiện hành ngày `20/12/2026`: `69/69` ở `01`–`04`, `81/81` khi thêm `05`, 0 skip, PDF `64` trang, `26` slide (xem `AGENTS.md` §11). Không dùng tệp này làm nguồn số liệu.
**Hạn nộp:** 20/12/2026
**Mức hoàn thành tổng thể ước tính:** **khoảng 87%**

## 1. Kết luận chung

Đồ án đã hoàn thành phần lớn phần kỹ thuật cốt lõi, dữ liệu, kiểm chứng, báo cáo và slide. Dự án đang ở giai đoạn **hoàn thiện nộp chính thức**: cần nghiệm thu Dashboard, review cuối, sửa lỗi còn sót, xuất PDF và hoàn tất hai video Tuần 9.

Nên coi đồ án ở trạng thái **“có thể bảo vệ được nhưng chưa sẵn sàng nộp”**.

## 2. Tiến độ theo đầu ra

| Hạng mục                          | Tình trạng                                     | Nhận xét                                                                                                                       |
| --------------------------------- | ---------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------ |
| Đề cương, kế hoạch Tuần 4–8       | Đã hoàn thành                                  | Có tài liệu Markdown/Word/Excel tương ứng.                                                                                     |
| Thu thập và chuẩn hóa dữ liệu     | Đã hoàn thành                                  | METR-LA, PEMS-BAY, Hàng Xanh và Open-Meteo đã có đầu ra.                                                                       |
| PySpark GIGO và Parquet           | Đã hoàn thành                                  | Cổng A đã xác nhận trên toàn bộ dữ liệu.                                                                                       |
| Benchmark Pandas vs. PySpark      | Đã hoàn thành                                  | Có kết quả 1M–16,94M dòng, hình và báo cáo phân tích.                                                                          |
| Exact KNN vs. Spark LSH vs. FAISS | Đã hoàn thành ở mức thực nghiệm chính          | Có kết quả raw/clean và giới hạn phạm vi rõ ràng.                                                                              |
| Dashboard Streamlit 4 trang       | Tự động kiểm thử đạt, chờ nghiệm thu trực quan | AppTest 4/4 trang PASS; đã mở ứng dụng và kiểm tra điều hướng/trang GIS. Checklist PASS/FAIL và ảnh minh họa của nhóm còn chờ. |
| Báo cáo Word và slide             | Khá hoàn chỉnh, chưa khóa bản cuối             | Cả báo cáo và bộ 26 slide đã đồng bộ Cổng A/B; cần review chỉnh text và xuất PDF.                                              |
| Video Tuần 9                      | Chưa hoàn thành                                | Có kịch bản; cần quay và kiểm tra thời lượng/nội dung.                                                                         |
| Kiểm thử                          | PASS                                           | Chạy lại toàn bộ 4 nhóm: **28/28 unit test PASS**; test AppTest chuyển qua đủ 4 view, không ngoại lệ.                          |

## 3. Các bằng chứng kỹ thuật đã đạt

- **Cổng A — GIGO:** xác nhận khớp 100% trên 24.032.004 ô/24.03M hàng và 532 cảm biến.
- **METR-LA:** 7.094.304 hàng nguồn, 6.543.256 hàng sạch; 24.254 nội suy, 551.048 hàng loại.
- **PEMS-BAY:** 16.937.700 hàng nguồn, 16.937.179 hàng sạch; 521 số 0 và 347 điểm ngoài phạm vi được xử lý; 521 điểm >80 mph bị loại.
- **Cổng B — đối chứng K7:** đã có 75 dòng `status=ok` theo 6 `run_id` ngày 09/12 và kết quả raw/clean quy mô lớn.
- **Spark tuning:** có cấu hình tuned, 48 shuffle partitions, kết quả quét 1M–16,94M dòng và giải pháp Parquet trung gian thay `toPandas()`.
- **Dashboard:** có 4 trang Tổng quan, GIS, Benchmark Explorer và LSH/ANN Explorer; AppTest 4/4 trang PASS.
- **Báo cáo:** có quyển Word, slide, bản thảo Chương 1–3, checklist truy vết số liệu và script tái lập.

## 4. Trạng thái kiểm thử

Các nhóm test đã chạy:

- `02_pyspark_gigo`: **15/15 test PASS**.
- `04_hcm_dashboard`: **4/4 test PASS**, gồm test AppTest điều hướng qua đủ 4 trang.
- `05_report_slides`: **1/1 test PASS**.
- `03_benchmarks_similarity`: **8/8 test PASS**, gồm `test_plot_recall_latency.py` 2/2 ở chế độ UTF-8.

Tổng kiểm thử hiện tại: **28/28 unit test PASS**; AppTest chuyển qua đủ 4 view và không có ngoại lệ. Browser smoke check xác nhận ứng dụng local phản hồi HTTP 200 và trang GIS hiển thị; đây chưa thay thế checklist nghiệm thu trực quan của nhóm.

## 5. Việc còn lại trong Tuần 9

### Bắt buộc trước nộp

1. Duy/nhóm hoàn tất nghiệm thu trực quan Dashboard: checklist PASS/FAIL cho 4 trang, đối chiếu raw/clean, bộ lọc, đơn vị, nguồn dữ liệu và ảnh minh họa.
2. Review chéo báo cáo/slide/kịch bản: đối chiếu tên, MSSV, số liệu, ký hiệu `[OK-MAIN]`, `[OK-LOCAL]`, `[PENDING]` và giới hạn phạm vi; lỗi gõ đã phát hiện trong kịch bản Slide Buổi 8 đã sửa.
3. Sau khi chèn ảnh và khóa nội dung, mở Word, cập nhật toàn bộ field/TOC (`Ctrl+A`, `F9`), rà trang bìa/bảng/hình và xuất PDF từ Word; kiểm tra lại số trang, mục lục, font và bảng/hình trong PDF.
4. Chuẩn bị và quay 2 video theo kịch bản; kiểm tra thời lượng, âm thanh, số liệu trên màn hình và `run_id` benchmark.
5. Dọn repository và kiểm kê thư mục nộp; không để file tạm, ảnh lỗi, kết quả trùng hoặc nội dung mâu thuẫn.

### Nên làm thêm

- Duy trì log test có ngày chạy, phiên bản Python và môi trường.
- Lưu checklist và ảnh nghiệm thu Dashboard vào file bằng chứng.
- Rà thêm DOI/ISBN và trích dẫn trong báo cáo, slide.
- Viết mục giới hạn rõ ràng: dữ liệu Hàng Xanh là case study minh họa, không dùng để kết luận tác động giao thông–thời tiết với dữ liệu Mỹ.

## 6. Đánh giá rủi ro

| Rủi ro                             | Mức        | Hậu quả                                      | Biện pháp                                                                            |
| ---------------------------------- | ---------- | -------------------------------------------- | ------------------------------------------------------------------------------------ |
| Sai text hoặc số liệu cuối báo cáo | Trung bình | Giảm uy tín và dễ bị trừ điểm                | Review bắt buộc, đối chiếu checklist và khóa số liệu.                                |
| Test Windows/Unicode thất bại      | Thấp       | Không tái lập đầy đủ                         | Đã chạy lại 28/28 PASS với UTF-8; giữ lệnh/môi trường trong hồ sơ.                   |
| Dashboard chưa được nghiệm thu đủ  | Trung bình | Chưa có minh chứng nghiệm thu trực quan cuối | AppTest 4/4 và browser smoke check đã PASS; nhóm hoàn tất checklist và ảnh minh họa. |
| Video chưa thống nhất thông điệp   | Trung bình | Bị đánh giá thiếu sản phẩm Tuần 9            | Dùng kịch bản hiện có và tập dượt trước quay.                                        |
| File dư/biến hơn trong thư mục nộp | Thấp       | Gây nhầm lẫn                                 | Kiểm kê file theo README và làm bản nộp riêng.                                       |

## 7. Trạng thái hiện tại của Git

Repository đang ở nhánh `main`, đồng bộ `origin/main` trước phiên làm việc này. Các cập nhật lần này chưa commit: bổ sung test AppTest đa trang, cập nhật hồ sơ tiến độ/checklist/kịch bản, và đồng bộ nguồn cùng file Word/slide liên quan. Lỗi đánh máy đã sửa; PDF chưa xuất vì máy hiện tại không có Word/LibreOffice.

## 8. Khuyến nghị

Ưu tiên hoàn thành theo thứ tự:

1. Nghiệm thu trực quan Dashboard và bàn giao ảnh.
2. Review chéo, khóa nội dung Word/slide/kịch bản.
3. Cập nhật field/TOC, xuất và kiểm tra PDF.
4. Quay hai video; kiểm thử cuối và kiểm kê hồ sơ nộp.

**Kết luận:** Đồ án đã gần hoàn tất phần công nghệ và nghiên cứu. Việc nộp thành công chủ yếu phụ thuộc vào chất lượng hoàn thiện tài liệu, kiểm thử cuối và bảo đảm thống nhất giữa báo cáo, slide, Dashboard và video.
