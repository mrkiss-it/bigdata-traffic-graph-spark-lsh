# PHÂN CÔNG — NGUYỄN DUY KHANG (`26410055`)

## Vai trò
- Kỹ sư Spark/Parquet và benchmark KNN vs. LSH vs. FAISS.

## Công việc đã hoàn thành

- [DONE] Hoàn thành Cổng B (PR #15): bổ sung kết quả đối chứng K7 trên tập sạch, `+75` dòng `status=ok`, `6 run_id`.
- [DONE] Đồng bộ số liệu benchmark vào phần phân tích Chương 3 theo các mốc đã chạy.
- [DONE] Hỗ trợ hardening và kiểm thử lại, giữ kết quả unit test tổng thể (ngày `19/12`: `69/69` ở `01`–`04`, `81/81` khi thêm `05`, 0 skip).

## Công việc cần hoàn thành trong Tuần 9

1. [DONE] Rà lại toàn bộ số benchmark được dùng trong Word/slide/video: dataset, số vector, stride, recall, latency.
2. [DONE] Xác nhận các cấu hình `skipped/failed` vẫn được ghi chú đúng, không trình bày như kết quả hoàn tất.
3. [TODO] Chốt bảng số liệu benchmark cuối để Hôn khóa tài liệu.
4. [TODO] Hỗ trợ kiểm tra chéo phần thuật toán khi nhóm dựng video thuyết trình.

## Đầu ra bắt buộc

- Bảng số liệu benchmark cuối đã xác nhận.
- Ghi chú giới hạn phương pháp (LSH chỉ đo ở phạm vi đã nêu) khớp giữa báo cáo và video.

## Phụ thuộc

- [BLOCKED] Chờ phiên bản tài liệu gần cuối từ Hôn để so sánh và chốt số liệu cuối.
