# Bộ Câu Hỏi Phản Biện & Cách Trả Lời Kiểu Sinh Viên Hiểu Bản Chất — Nhóm 11

- **Môn học:** Phân tích dữ liệu lớn (Big Data Analytics – DS200, UIT – ĐHQG-HCM)
- **GVHD:** TS. Hà Minh Tân
- **Cách dùng tài liệu này:** Mỗi câu đều chia làm 2 phần:
  1. **Hiểu bản chất:** Giải thích nôm na để bạn thật sự *hiểu*, không cần học thuộc lòng.
  2. **Cách nói với thầy:** Văn phong tự nhiên kiểu sinh viên đứng bảo vệ, có kèm sẵn số liệu chốt của nhóm.

---

## Bảng số liệu "bỏ túi" để nhớ khi thầy hỏi bất ngờ

| Phần | Chỉ cần nhớ mấy con số này |
| :--- | :--- |
| **Dữ liệu Mỹ** | **METR-LA:** 207 cảm biến, **7,09 triệu dòng**, CSV 69,4 → Parquet **9,8 MiB (7,1×)**.<br>**PEMS-BAY:** 325 cảm biến, **16,94 triệu dòng**, CSV 81,8 → Parquet **25,4 MiB (3,2×)**. |
| **GIGO** | METR-LA có **8,11% số 0.0** (575K ô) → nội suy **24.254 ô**, loại **551.048 dòng**, cứu thêm **+150.886 cửa sổ**.<br>PEMS-BAY sạch 99,99%, nội suy **868 ô**, loại **521 dòng > 80 mph**, có **1 giờ khuyết DST** ngày 12/03/2017 (= 3.900 ô). |
| **Spark Tuning** | **48 phân hoạch** (8×6 lõi) + AQE 16 MiB + Kryo: xuất cửa sổ nhanh hơn **25%** (47,75→36 s), giảm **34% RAM**.<br>Đẩy qua **Parquet tạm + PyArrow** giúp xuất trọn **16,92M vector** chỉ với driver **2 GB**. |
| **Pandas vs. Spark** | Máy 4 CPU / 3,82 GiB (tách mở Spark 3,08 s): **1M–5M** Pandas nhanh hơn; từ **10M** Spark vượt (GroupBy **1,40×**); **16,94M** phép Rolling thì Pandas chạm trần **3.200 MiB**, Spark xong trong **4,18 s (2.185 MiB)**. |
| **ANN (Tìm kiếm)** | **Chịu tải (`stride=1`):** HNSW đạt **0,204 ms** (nhanh gấp **113×**, 6,28M LA) và **0,516 ms** (**158×**, 16,92M BAY, Recall 0,974–0,997).<br>**Spark BRP-LSH:** giữ **82%–97%** ứng viên, chậm **281–1.452 ms**, join 1,41M bị OOM.<br>**Mở rộng (`temporal`, 12D/24D):** **IVF-Flat** rất ngon (Recall **0,997**, index 66,4 MiB nhẹ hơn HNSW **5,7×**); **IVF-PQ** nhẹ (14,3 MiB) nhưng Recall tụt còn **0,595** (12D) và **0,375** (24D). |
| **Hàng Xanh & Mưa** | **20 nút**, **37 cung** (9 cung 1 chiều), $\sigma = 626{,}83\text{ m}$, GIS đạt **19/20** (cảnh báo nút biên `HX_20` ở 1.117,4 m).<br>Open-Meteo **90 ngày (2.160 giờ)**: 88 ngày mưa (696,5 mm), mưa to ≥ 2 mm/h hay rơi vào **13h–17h**. |

---

## 1. Tổng quan, 5V & Phạm vi đề tài
*(Phụ trách: Trần Hoàng Hôn + cả nhóm)*

### Câu 1. File CSV có 70–80 MB, nén Parquet còn 35 MB thôi — sao gọi là Big Data? Có đang "dùng dao mổ trâu giết gà" không?
- **Hiểu bản chất:** File trên đĩa nhỏ là nhờ nén số, nhưng khi bung ra thành từng dòng rồi trượt cửa sổ thì số lượng bảng và mảng trong RAM phình lên rất lớn, đủ làm sập công cụ máy đơn như Pandas.
- **Cách nói với thầy:**
  > "Dạ thưa thầy, nhìn dung lượng file trên đĩa thì đúng là nhỏ do dữ liệu chủ yếu là số thực nên nén tốt ạ. Nhưng khi mình bung ra xử lý thì tổng hai tập lên tới **24 triệu dòng**, còn lúc trượt cửa sổ `stride = 1` nó sinh ra gần **17 triệu vector**. Thực tế lúc tụi em chạy phép tính trung bình trượt 60 phút ở 17 triệu dòng thì Pandas đã chạm trần RAM 3,2 GB và bị dừng, còn lúc gọi `toPandas()` trên Spark thì tràn luôn JVM Heap. Ngoài dung lượng lúc xử lý ra thì bài toán còn đụng đủ 5V như dữ liệu bẩn tới 8,11% mất tín hiệu trên METR-LA và kết hợp 4 loại dữ liệu khác nhau từ chuỗi thời gian, đồ thị đến API thời tiết ạ."

### Câu 2. Dữ liệu giao thông ở Mỹ (2012, 2017) còn bản đồ và thời tiết lại ở TP.HCM (2026) — hai phần này không ăn nhập với nhau sao lại ghép chung một đồ án?
- **Hiểu bản chất:** Ở Việt Nam không có sẵn bộ dữ liệu tốc độ giao thông mở hàng chục triệu dòng như Mỹ nên không thể dùng dữ liệu VN để đo Spark/FAISS; ngược lại, không được phép lấy mưa TP.HCM ghép bừa vào tốc độ Mỹ để phân tích vì sai hoàn toàn về mặt khoa học.
- **Cách nói với thầy:**
  > "Dạ thưa thầy, ngay từ đầu tụi em cố tình **tách làm 2 nhánh độc lập** chứ không ghép chéo ạ. Nhánh 1 dùng METR-LA và PEMS-BAY vì đây là hai bộ dữ liệu chuẩn công khai đủ lớn (24 triệu dòng) để kiểm chứng Spark, GIGO và ANN. Nhánh 2 là case study ở Ngã tư Hàng Xanh để tụi em làm quen với mạng đường đô thị Việt Nam phức tạp có nhiều đường một chiều và mưa chiều nhiệt đới. Tụi em giữ tách biệt để không vi phạm nguyên tắc khoa học khi ghép dữ liệu lệch không gian–thời gian, đồng thời chuẩn bị sẵn đồ thị và ma trận trọng số $W$ để sau này nếu có dữ liệu tốc độ thực tế ở TP.HCM thì cắm vào chạy ngay được ạ."

### Câu 3. Tại sao không làm mô hình AI dự báo kẹt xe (LSTM, ST-GNN) mà chỉ dừng ở làm sạch và tìm kiếm tương đồng? Tìm 10 khung giờ giống nhất để làm gì?
- **Hiểu bản chất:** Đề tài này thuộc môn *Phân tích dữ liệu lớn* nên trọng tâm là bài toán hệ thống & thuật toán dữ liệu lớn (Spark, Parquet, LSH/ANN), không phải môn Deep Learning. Còn tìm 10 khung giờ lịch sử giống nhất rất có ích trong vận hành: thấy kẹt giống một ngày nào đó trong quá khứ thì biết trước tình hình sắp tới sẽ diễn biến ra sao.
- **Cách nói với thầy:**
  > "Dạ thưa thầy, tụi em xác định trọng tâm môn Phân tích dữ liệu lớn là xử lý hạ tầng dữ liệu lớn, làm sạch GIGO và tăng tốc tìm kiếm trên hàng chục triệu vector — những phần mà các bài báo Deep Learning như DCRNN thường bỏ qua vì họ chỉ đọc file HDF5 trên một máy. Về mặt ứng dụng, việc tìm nhanh top-10 khung giờ 60 phút giống hiện tại nhất dưới 1 mili-giây giúp trung tâm điều phối tra ngay các kịch bản ùn tắc tương tự trong quá khứ để biết hướng xử lý, hoặc dùng làm dự báo kiểu KNN phi tham số, và dữ liệu Parquet sạch + ma trận $W$ tụi em xuất ra cũng sẵn sàng làm đầu vào nếu mở rộng sang ST-GNN ạ."

### Câu 4. Toàn bộ Spark đều chạy `local[*]` trên 1 máy đơn — lấy gì đảm bảo đưa lên cụm nhiều máy (cluster) nó chạy ngon?
- **Hiểu bản chất:** Sinh viên không có cụm máy chủ thật nên phải chạy đa lõi trên 1 máy, nhưng code đã viết đúng "chuẩn Spark phân tán" (không kéo về Python xử lý bằng vòng lặp), nên mang lên cluster không cần đập đi viết lại.
- **Cách nói với thầy:**
  > "Dạ tụi em có ghi rõ đây là hạn chế số 1 của nhóm do điều kiện thiết bị chỉ có máy đơn và VM nên chưa đo được độ trễ mạng giữa các node. Tuy nhiên, toàn bộ pipeline tụi em đều viết bằng Spark SQL/DataFrame, lưu Parquet phân vùng theo tháng, tính cửa sổ phân hoạch theo `sensor_id` và broadcast ma trận kề nhỏ, không dùng vòng lặp Python tuần tự trên dữ liệu lớn. Nhờ vậy khi đẩy lên cụm YARN hay Kubernetes thì logic code giữ nguyên, mình chỉ cần chỉnh lại số executor và `shuffle.partitions` rồi đo lại chi phí truyền mạng thôi ạ."

---

## 2. Apache Spark, Parquet & Tinh chỉnh hiệu năng
*(Phụ trách: Nguyễn Duy Khang)*

### Câu 5. Tại sao sắp xếp `(timestamp, sensor_id)` lại nén còn 9,8 MiB còn đảo lại `(sensor_id, timestamp)` thì phình lên 20,9 MiB? Xếp kiểu đó có làm chậm hàm Window theo `sensor_id` không?
- **Hiểu bản chất:** Parquet lưu theo cột và rất thích các giá trị **giống hệt nhau nằm liền kề nhau** (nén RLE chỉ cần ghi "giá trị X lặp 207 lần"). Nếu xếp theo `timestamp` trước thì cột `timestamp` lặp cực nhiều nên file siêu nhỏ. Đổi lại lúc gom theo `sensor_id` thì Spark phải xào (shuffle) lại một lần.
- **Cách nói với thầy:**
  > "Dạ tại vì Parquet nén theo cột bằng mã hóa từ điển và RLE ạ. Khi tụi em xếp theo `(timestamp, sensor_id)`, cứ mỗi mốc 5 phút sẽ có 207 dòng liên tiếp giống hệt nhau cột `timestamp` trên METR-LA, nên cột thời gian được nén gọn lại tối đa, file chỉ còn 9,8 MiB. Nếu đảo ngược lại thì cột `timestamp` nhảy liên tục từ đầu đến cuối từng cảm biến nên nén kém đi, phình lên 20,9 MiB. Đúng là xếp vậy thì khi chạy Window theo `sensor_id` Spark vẫn phải shuffle một lần, nhưng đây là sự đánh đổi chủ động của tụi em để giảm mạnh dung lượng lưu trữ và lọc nhanh theo thời gian ạ."

### Câu 6. Sao lại ép dùng kiểu `TIMESTAMP_NTZ` (không múi giờ) thay vì `TIMESTAMP` chuẩn UTC?
- **Hiểu bản chất:** Kiểu `TIMESTAMP` bình thường trong Spark sẽ tự động đổi giờ theo múi giờ của máy tính đang chạy (ví dụ máy ở VN tự cộng/trừ múi giờ Mỹ), làm lệch hết giờ cao điểm gốc và dễ lỗi ngay chỗ đổi giờ mùa hè (DST) của Mỹ.
- **Cách nói với thầy:**
  > "Dạ vì dữ liệu METR-LA và PEMS-BAY gốc đã ghi theo giờ địa phương California mà không gắn nhãn múi giờ. Trong Spark, nếu dùng kiểu `TIMESTAMP` có múi giờ thì khi đem qua máy có cấu hình `session.timeZone` khác nhau (như máy ở Việt Nam UTC+7), Spark sẽ tự dịch giờ hoặc làm sai lệch bước nhảy giờ mùa hè DST của PEMS-BAY. Nên tụi em quy ước dùng `TIMESTAMP_NTZ` để khóa cứng nhãn giờ gốc không bị máy tự sửa. Còn nếu làm hệ thống thật đa múi giờ thì sẽ chuẩn hóa về UTC kèm thêm cột múi giờ địa phương ạ."

### Câu 7. Bước tạo cửa sổ trượt phát sinh mấy lần Shuffle? Có sợ bị lệch tải (Data Skew) không?
- **Hiểu bản chất:** Gom theo `sensor_id` là kéo dữ liệu cùng cảm biến về chung chỗ (1 lần shuffle). Sau đó mỗi cảm biến tự sắp xếp theo giờ và trượt cửa sổ ngay tại chỗ. Do cảm biến nào cũng đo chung số ngày như nhau nên chia đều, không cảm biến nào bị "béo" bất thường.
- **Cách nói với thầy:**
  > "Dạ bước này chỉ phát sinh đúng **1 pha Shuffle** (Wide Dependency) khi `Window.partitionBy("sensor_id")`, còn sau đó sắp xếp cục bộ theo `timestamp` và trượt cửa sổ 12 bước là chạy song song ngay trong từng phân hoạch. Pipeline này không bị Data Skew vì toàn bộ 207 cảm biến METR-LA đều có đúng 34.272 mốc thời gian, còn 325 cảm biến PEMS-BAY đều có 52.116 mốc nên tải giữa các cảm biến rất đều nhau ạ."

### Câu 8. Trong Bảng 3.2, sao ở mốc 10 triệu dòng bản "tinh chỉnh 48 phân hoạch" chạy `rolling` (5,84 s) lại chậm hơn cả bản mặc định (4,96 s) và 8 phân hoạch (5,38 s)?
- **Hiểu bản chất:** Chia nhỏ thành nhiều phân hoạch thì nhẹ RAM hơn (vì mỗi gói dữ liệu nhỏ hơn), nhưng ở dữ liệu vừa vừa thì tốn thêm chút công chia việc nên thời gian có thể nhỉnh lên một xíu. Lên dữ liệu lớn nhất (16,94M) mới thấy rõ lợi ích cả tốc độ lẫn RAM.
- **Cách nói với thầy:**
  > "Dạ ở mốc 10 triệu dòng, đúng là bản tinh chỉnh 48 phân hoạch hơi nhỉnh thời gian lên 5,84 s do chi phí điều phối nhiều phân hoạch nhỏ hơn, nhưng bù lại nó giảm RAM rất tốt — từ 2.972 MiB của mặc định xuống còn **2.092 MiB**. Và khi đẩy lên toàn tập **16,94 triệu dòng**, lúc dữ liệu đủ nặng để phát huy độ song song trên 6 lõi thì cấu hình 48 phân hoạch thắng toàn diện: `export_windows` giảm từ 47,75 s xuống 36,00 s (nhanh hơn 1,33×) và tiết kiệm được 31%–40% RAM đỉnh ạ."

### Câu 9. Tại sao `toPandas()` lại chết OOM trên 16,92 triệu vector, còn ghi ra Parquet tạm rồi dùng PyArrow đọc lại thì sống khỏe? Không sợ đọc ghi đĩa chậm à?
- **Hiểu bản chất:** `toPandas()` bắt Java (JVM) gom hết 17 triệu mảng vào bụng cùng một lúc rồi bơm sang Python nên "bội thực" chết tràn RAM. Ghi ra file Parquet tạm thì Spark ghi tới đâu xả RAM tới đó, xong việc tắt/giải phóng, rồi Python dùng PyArrow đọc thẳng vào mảng NumPy nên nhẹ hơn nhiều.
- **Cách nói với thầy:**
  > "Dạ vì hàm `toPandas()` trên cột kiểu mảng phải kéo toàn bộ dữ liệu vào JVM Heap rồi mới chuyển đổi sang Python cùng lúc nên với 16,92 triệu vector là tràn ngay JVM Heap. Khi tụi em đổi sang tách thành 12 cột `float32`, cho Spark ghi tuần tự ra Parquet tạm trên SSD rồi dùng PyArrow đọc thẳng vào mảng NumPy đã cấp phát sẵn, thì bộ nhớ JVM và Python không còn đè lên nhau nữa. Tưởng ghi đĩa sẽ chậm nhưng thực tế trên METR-LA 6,28M nó lại **nhanh hơn gấp đôi** (22,8 s so với 53,0 s của `toPandas()`), giảm RAM từ 6.265 xuống 3.422 MiB, và xuất trọn 16,92M vector PEMS-BAY chỉ với driver 2 GB ạ."

---

## 3. Tiền xử lý GIGO & Kiểm chứng Gate A
*(Phụ trách: Phạm Thành Trung)*

### Câu 10. Sao nhóm dám khẳng định số `0.0` trên METR-LA là lỗi mất tín hiệu chứ không phải kẹt xe đứng yên?
- **Hiểu bản chất:** Nếu là kẹt xe thì phải xảy ra vào giờ cao điểm và chỉ ở vài tuyến đường; đằng này `0.0` xuất hiện nhiều nhất lúc nửa đêm và có lúc cả 207 cảm biến đều bằng 0 cùng lúc → chắc chắn là lỗi truyền/mất điện cảm biến.
- **Cách nói với thầy:**
  > "Dạ tụi em kiểm toán kỹ rồi mới kết luận chứ không đoán ạ. Có 3 dấu hiệu rất rõ: thứ nhất, có nhiều thời điểm cả **207/207 cảm biến** đồng loạt báo 0.0; thứ hai, khi tụi em vẽ biểu đồ theo giờ thì tỷ lệ 0.0 lại **cao nhất lúc 0 giờ đêm (10,45%)** — giờ đường vắng nhất — chứ không phải giờ cao điểm; thứ ba, có cảm biến như mã `718076` mất tín hiệu tới 20,1% tức tương đương hơn 22 ngày. Còn kẹt xe thật trong dữ liệu vẫn có vận tốc dương rất nhỏ, ví dụ 0,33 mph trên METR-LA và 3,0 mph trên PEMS-BAY ạ."

### Câu 11. Tại sao chỉ nội suy tối đa 3 bước (15 phút)? Sao dùng nội suy tuyến tính (kẻ đường thẳng) mà không dùng Spline hay điền trung vị?
- **Hiểu bản chất:** Mất tín hiệu 5–15 phút thì tốc độ xe chưa kịp đổi đột ngột nên nối thẳng hai đầu là an toàn, hợp lý nhất. Mất lâu hơn (ví dụ 1–2 tiếng) thì mình không biết ở giữa có kẹt xe hay không — điền bừa vào là tự chế dữ liệu giả. Còn Spline đường cong dễ bị vọt quá tốc độ thật, trung vị thì làm chuỗi bị gãy khúc.
- **Cách nói với thầy:**
  > "Dạ trên cao tốc, trong vòng 15 phút (tối đa 3 bước thiếu liên tiếp, tức 2 mốc neo cách nhau không quá 20 phút) thì vận tốc biến thiên tương đối đều, nên nội suy tuyến tính giữ được xu hướng tự nhiên mà không bị dao động vọt biên như Spline bậc cao, cũng không tạo đường nằm ngang giả như forward-fill hay điền trung vị. Còn nếu mất tín hiệu kéo dài hơn 15 phút thì trong khoảng đó giao thông có thể đã chuyển từ thông thoáng sang ùn tắc, nếu vẫn cố điền sẽ vi phạm nguyên tắc GIGO nên tụi em quyết định bỏ luôn ạ."

### Câu 12. Nội suy tuyến tính hai đầu dùng cả điểm ở tương lai (`t_b`) — vậy đem tập sạch này đi huấn luyện mô hình dự báo có bị "nhìn trộm tương lai" (Data Leakage) không?
- **Hiểu bản chất:** Đúng là nội suy hai đầu có nhìn điểm sau nên chỉ hợp cho xử lý dữ liệu lịch sử đã qua (batch). Muốn dùng cho dự báo thời gian thực thì không được nhìn tương lai — và nhóm đã tính trước chuyện này trong code rồi!
- **Cách nói với thầy:**
  > "Dạ đúng thưa thầy, nội suy hai đầu là phi nhân quả nên tụi em có ghi rõ trong báo cáo và slide là chỉ dùng cho xử lý lô dữ liệu lịch sử và kiểm chứng Gate A. Để tránh rò rỉ dữ liệu nếu sau này đem đi dự báo trực tuyến, trong file `gigo_cleaning.py` tụi em đã viết sẵn hai cờ bảo vệ: `--causal-only` để chỉ nội suy từ quá khứ trở về trước (tuyệt đối không đọc `next_anchor`), và `--split-ts` để khóa tính IQR chỉ trên tập train và cấm nội suy bắc cầu qua mốc chia train/test ạ."

### Câu 13. Tính hàng rào IQR ra cả triệu điểm ngoại lai mà lại để chế độ `flag` không xóa — vậy tính làm chi cho tốn công?
- **Hiểu bản chất:** Trên cao tốc 90% thời gian xe chạy đều ~65 mph nên IQR rất hẹp, kéo ngưỡng dưới lên tận 43–54 mph. Nếu cứ áp máy móc công thức IQR để xóa thì xóa sạch luôn... những lúc kẹt xe thật! Tính IQR là để chứng minh bằng số liệu lý do *tại sao không được xóa theo IQR*.
- **Cách nói với thầy:**
  > "Dạ tụi em tính IQR trước hết là để kiểm chứng xem có nên dùng thống kê IQR lọc ngoại lai tự động hay không. Kết quả cho thấy vì xe trên cao tốc Mỹ chạy rất ổn định quanh 60–68 mph nên khoảng IQR hẹp, làm hàng rào dưới bị đẩy lên tận 43 mph (METR-LA) và 54 mph (PEMS-BAY). Nếu xóa theo IQR thì mình sẽ xóa nhầm toàn bộ các đợt kẹt xe thật! Do đó tụi em chỉ để chế độ gắn cờ `flag` phục vụ kiểm toán phân bố, còn khi xóa cứng thì chỉ loại theo ngưỡng vật lý là ngoài khoảng `(0, 80] mph` thôi ạ."

### Câu 14. Sao GIGO xóa đi hơn 551 nghìn dòng trên METR-LA mà số cửa sổ 12 bước hợp lệ lại *tăng thêm* hơn 150 nghìn cửa sổ? Và sao bản sạch rồi vẫn phải kiểm tra `span = 55 phút`?
- **Hiểu bản chất:** Cứ tưởng tượng 1 hạt sạn `0.0` nằm giữa chuỗi 1 ngày sẽ làm hỏng cả 12 cửa sổ trượt đi qua nó. Nhờ nội suy vá lại 24 nghìn hạt sạn ngắn nên ta cứu sống lại cả trăm nghìn cửa sổ! Còn 551 nghìn dòng bị xóa vốn đã là các đoạn mất tín hiệu dài (vốn không tạo được cửa sổ hợp lệ nào). Vì xóa đoạn dài để lại "hố trống" thời gian, nên lúc trượt cửa sổ vẫn phải kiểm tra mốc đầu cách mốc cuối đúng 55 phút kẻo nối tắt hai đầu hố lại với nhau.
- **Cách nói với thầy:**
  > "Dạ ở bước trượt 1, chỉ cần một ô `0.0` đơn lẻ nằm lọt giữa chuỗi là nó làm hỏng tới **12 cửa sổ liên tiếp** đi qua nó. Khi GIGO nội suy khôi phục được **24.254 điểm thiếu ngắn** trên METR-LA, tụi em cứu lại được lượng cửa sổ rất lớn, tính ròng tăng thêm **+150.886 cửa sổ**; còn 551.048 dòng bị xóa vốn thuộc các đoạn mất tín hiệu dài nên trước đó cũng không tạo được cửa sổ hợp lệ nào. Sau khi xóa đoạn dài và giữ nguyên bước nhảy giờ mùa hè DST (khuyết 1 giờ ngày 12/03/2017 trên PEMS-BAY = 3.900 ô), dữ liệu sạch vẫn còn các khoảng hở thời gian, nên bước tạo cửa sổ bắt buộc phải kiểm tra `end_ts - start_ts == 55 phút` để chắc chắn 12 mốc liên tiếp nhau thật chứ không nhảy cóc qua khoảng trống ạ."

---

## 4. Benchmark Pandas vs. PySpark
*(Phụ trách: Vũ Văn Duy)*

### Câu 15. Pandas chạy đơn luồng còn PySpark chạy 4 luồng (`local[*]`) thì so có công bằng không? Sao không so với Polars hay DuckDB?
- **Hiểu bản chất:** Mình đang so giữa 2 đại diện kinh điển học trong môn: cách làm truyền thống phổ biến nhất (Pandas) với engine phân tán (PySpark). Cũng nên thừa nhận thẳng Polars/DuckDB nhanh hơn Pandas trên 1 máy nhưng vẫn bị giới hạn bởi RAM 1 máy.
- **Cách nói với thầy:**
  > "Dạ thưa thầy, mục tiêu của tụi em là đối chiếu hai đại diện tiêu biểu của môn học: thư viện xử lý đơn máy phổ biến nhất là Pandas với nền tảng phân tán PySpark. Thực ra ở bước đọc file `pd.read_parquet` dùng engine PyArrow thì Pandas cũng tận dụng đa luồng rồi, nhưng đến phép `groupby` và `rolling` thì Pandas bị giới hạn đơn luồng và nhân bản nhiều bộ nhớ trung gian. Tụi em cũng biết các công cụ mới như Polars hay DuckDB xử lý trên 1 máy rất nhanh, nhưng khi dữ liệu vượt quá khả năng của một máy đơn thì vẫn cần mô hình phân tán như Spark; tụi em sẽ ghi nhận Polars/DuckDB là hướng đối chiếu thêm rất hay ạ."

### Câu 16. Tại sao lại chạy Kịch bản 2 trên máy nhỏ 3,82 GiB RAM và đặt trần 3.200 MiB? Nếu đem qua máy 16 GB RAM (như máy chạy ANN) thì Pandas có chết ở 17M dòng đâu?
- **Hiểu bản chất:** Đặt trần 3,2 GB giống như mình thử nghiệm trên một container/VM 4 GB để nhìn thấy rõ **quy luật phình RAM tuyến tính** của Pandas (~200 MiB mỗi triệu dòng). Trên máy 16 GB thì 17M dòng chưa chết, nhưng cứ nhân lên 60–70M dòng là cũng chết y hệt.
- **Cách nói với thầy:**
  > "Dạ tụi em chạy trên máy 3,82 GiB và đặt ngưỡng giám sát 3.200 MiB là để mô phỏng môi trường máy chủ/container có ngân sách RAM cố định (cỡ 4 GB), từ đó quan sát rõ điểm gãy bộ nhớ của Pandas thay vì để hệ điều hành treo máy. Đúng là trên máy 16 GB thì Pandas sẽ chạy qua được 16,94 triệu dòng, nhưng qua các mốc 1M, 5M, 10M tụi em đo được RAM phép rolling của Pandas tăng gần tuyến tính cỡ **200 MiB cho mỗi triệu dòng**. Điều đó cho thấy nếu dữ liệu tăng lên khoảng 60–70 triệu dòng (chỉ vài tháng của ~1.000 cảm biến) thì máy 16 GB Pandas cũng sẽ OOM, còn PySpark vẫn kiểm soát được bộ nhớ nhờ chia phân hoạch và cơ chế spill ra đĩa ạ."

### Câu 17. Tụi em tách thời gian khởi động Spark (3,08 s) ra riêng — nếu cộng cả 3,08 s vào thì ở 10M dòng PySpark còn nhanh hơn Pandas không?
- **Hiểu bản chất:** Mở Spark lên giống như khởi động máy phát điện — mất công bật 1 lần đầu (3 s), sau đó dùng liên tục cho hàng chục tác vụ. Nếu chỉ làm 1 việc bé xíu rồi tắt thì Pandas nhanh hơn thật.
- **Cách nói với thầy:**
  > "Dạ nếu chỉ chạy đúng 1 tác vụ nhỏ dưới 10 triệu dòng rồi tắt hẳn tiến trình thì cộng thêm 3,08 s khởi động JVM vào, Pandas sẽ nhanh hơn ạ. Tụi em tách riêng 3,08 s (và ghi rõ trong báo cáo) vì trong thực tế vận hành pipeline, một `SparkSession` chỉ khởi tạo một lần rồi chạy nối tiếp rất nhiều tác vụ làm sạch, tổng hợp và xuất vector. Kết quả này cũng giúp rút ra lời khuyên thực tế: dữ liệu nhỏ dưới vài triệu dòng cứ dùng Pandas cho gọn, còn từ 10 triệu dòng trở lên hoặc chạy pipeline nhiều bước thì chuyển sang PySpark mới có lợi ạ."

---

## 5. Tìm kiếm tương đồng (Exact KNN, Spark LSH, FAISS) & Đồ thị 24D
*(Phụ trách: Nguyễn Duy Khang)*

### Câu 18. Tại sao đo độ giống nhau giữa các chuỗi vận tốc bằng khoảng cách Euclid ($L_2$) mà không dùng Cosine?
- **Hiểu bản chất:** Cosine chỉ đo góc (hình dáng lên xuống), không quan tâm số to hay nhỏ. Một đường chạy đều 20 mph (kẹt cứng) với một đường chạy đều 65 mph (vắng tanh) đều nằm trên cùng 1 tia → Cosine = 1 (bảo giống nhau 100%) là vô lý!
- **Cách nói với thầy:**
  > "Dạ vì trong giao thông, **độ lớn tuyệt đối của vận tốc** quyết định trạng thái kẹt xe hay thông thoáng ạ. Nếu dùng Cosine, một chuỗi chạy đều 20 mph (đang kẹt nặng) và một chuỗi chạy đều 65 mph (đường thoáng) sẽ có góc bằng 0 nên Cosine bằng 1,0 — tức là nó coi hai trạng thái trái ngược hoàn toàn là giống hệt nhau. Dùng khoảng cách Euclid trực tiếp trên vận tốc (mph) thì phân biệt rạch ròi cả hình dạng diễn biến lẫn mức vận tốc thực tế ạ."

### Câu 19. Giải thích lỗi `float32` trong `FAISS IndexFlatL2` theo cách dễ hiểu nhất? Tại sao trừ trung bình `center()` lại sửa được?
- **Hiểu bản chất:** `float32` chỉ giữ được khoảng 7 chữ số có nghĩa. Khi tính hiệu bình phương bằng cách lấy 2 số rất lớn (cỡ 40.000) trừ cho nhau, mấy số lẻ nhỏ xíu phía sau bị cắt cụt mất (triệt tiêu số học), làm khoảng cách bị sai nhẹ và đảo thứ tự top-10. Khi trừ đi vận tốc trung bình (cỡ 58 mph), các số nhỏ hẳn xuống gần 0, nên phép trừ không còn mất độ chính xác nữa — mà dịch chuyển cả tập điểm đi một đoạn giống nhau thì khoảng cách giữa chúng không hề đổi!
- **Cách nói với thầy:**
  > "Dạ lúc mới chạy tụi em cũng khá bất ngờ khi thấy Exact KNN (`IndexFlatL2`) mà Recall@10 chỉ đạt 0,995 chứ không được 1,0. Kiểm tra kỹ thì do FAISS khai triển $\|x - q\|^2 = \|x\|^2 + \|q\|^2 - 2x^\top q$ bằng `float32`. Với vận tốc cao tốc cỡ 58 mph trên 12 chiều, giá trị $\|x\|^2$ lên tới ~40.000, nên lấy hai số cỡ 40.000 trừ cho nhau trên `float32` bị mất chữ số lẻ, gây sai số khoảng ~0,05 mph ở các cặp gần nhau và làm đảo thứ tự top-10. Tụi em xử lý bằng 2 bước: (1) trừ đi vector trung bình $\mu$ trước khi nạp FAISS — phép tịnh tiến này giữ nguyên 100% khoảng cách Euclid nhưng kéo độ lớn số xuống hàng chục lần; (2) lấy rộng ra $4k = 40$ ứng viên rồi tính lại khoảng cách chuẩn `float64`, nhờ đó Exact KNN đạt tròn 1,0000 ạ."

### Câu 20. Tại sao Spark BRP-LSH lại tệ như vậy (giữ tới 82%–97% ứng viên, chậm hàng trăm ms, join thì OOM)? LSH kém vậy sao?
- **Hiểu bản chất:** Lý thuyết LSH chuẩn cần 2 bước: **AND** (ghép nhiều hàm băm để ép điểm xa rớt ra ngoài) và **OR** (lặp nhiều bảng để vớt điểm gần). Nhưng thư viện `BucketedRandomProjectionLSH` của Spark chỉ làm mỗi **OR (`K=1`)**, thiếu mất bước AND nên thùng băm lọc gần như không nổi điểm xa — thành ra tốn công băm xong vẫn phải đi tính khoảng cách gần như toàn bộ dữ liệu!
- **Cách nói với thầy:**
  > "Dạ không phải lý thuyết LSH kém mà chủ yếu do **giới hạn cài đặt của Spark MLlib** ạ. Theo lý thuyết chuẩn của Indyk và Motwani, LSH phải kết hợp **khuếch đại AND ($K > 1$)** để loại mạnh các điểm xa và **OR ($L > 1$)** để giữ điểm gần. Nhưng `BucketedRandomProjectionLSH` trong Spark cố định $K = 1$ (chỉ có OR), nên ở không gian ít chiều ($d = 12$) gần như điểm nào cũng dễ trùng ít nhất 1 bảng băm — kết quả là lọc mãi vẫn giữ tới 82%–97% ứng viên, gần như quét vét cạn. Cộng thêm mỗi truy vấn đơn lại khởi tạo 1 Spark job mới nên trễ tới 300–1.450 ms, còn join theo lô ở 1,41 triệu vector thì sinh quá nhiều cặp ứng viên làm tràn RAM driver. Nếu muốn cải thiện trên Spark thì phải tự viết thêm tầng ghép khóa AND ($K$ hàm băm) hoặc Multi-Probe LSH ạ."

### Câu 21. Ở thí nghiệm lớn `stride = 1` (6,28M–16,92M vector), nhóm chia ngẫu nhiên làm các cửa sổ trùng nhau tới 11/12 bước — vậy có bị "ăn gian" khiến Recall của HNSW cao giả tạo không?
- **Hiểu bản chất:** Thừa nhận ngay là có trùng lặp cửa sổ nên không dùng thí nghiệm đó để khoe Recall đơn thuần, mà dùng nó để **ép tải (stress-test)** xem 17 triệu vector thì HNSW tốn bao nhiêu RAM và chạy nhanh cỡ nào. Còn để chấm Recall công bằng thì nhóm đã làm riêng thí nghiệm cắt theo thời gian có vùng đệm!
- **Cách nói với thầy:**
  > "Dạ đúng thưa thầy, ở `stride = 1` mà chia ngẫu nhiên thì hai cửa sổ lệch nhau 5 phút trùng tới 11/12 giá trị, nên tụi em ghi rất rõ trong báo cáo là phép đo 6,28M–16,92M này đóng vai trò **bài test chịu tải mật độ cao** để đo độ trễ và RAM khi số vector lên hàng chục triệu. Còn để đánh giá chất lượng Recall công bằng không bị rò rỉ, tụi em đã làm riêng loạt thí nghiệm mở rộng ở Mục 3.4.5 dùng **`stride = 12` (không chồng lấn)** và **chia theo trục thời gian (`temporal split`) có vùng đệm** tách hẳn tập chỉ mục với tập truy vấn — kết quả HNSW vẫn giữ Recall@10 rất cao từ 0,9855 đến 0,9985 ở độ trễ dưới 0,16 ms ạ."

### Câu 22. Ở Bảng 3.12 trên PEMS-BAY 16,92M, sao tăng `efConstruction` từ 40 lên 100 thì Recall@10 lại giảm nhẹ từ 0,9740 xuống 0,9620?
- **Hiểu bản chất:** Đồ thị xây kỹ hơn giúp tìm đường ngắn hơn nên dừng sớm hơn (duyệt ít nút ứng viên hơn), đôi khi chính việc dừng sớm ở cùng `efSearch = 64` lại bỏ sót 1–2 láng giềng sát nút. Nhìn tổng thể đường cong Recall–Latency thì chúng gần như trùng nhau.
- **Cách nói với thầy:**
  > "Dạ nếu nhìn cùng cột **Ứng viên** và **Độ trễ** ở Bảng 3.12 thì thấy rất rõ ạ: khi tăng `efConstruction` từ 40 lên 100, đồ thị kết nối gọn hơn nên ở cùng mức `efSearch = 64`, thuật toán duyệt **ít ứng viên hơn hẳn** (từ 0,0097% xuống 0,0073%) và độ trễ giảm từ 0,516 xuống 0,366 ms. Chính vì duyệt ít bước hơn cộng với yếu tố ngẫu nhiên khi dựng tầng HNSW nên Recall dao động nhẹ xuống 0,962. Khi tụi em vẽ cả đường cong đánh đổi Recall–Độ trễ (Hình 3.7) thì 3 đường gần như chồng lên nhau, nên chọn `efConstruction = 40` là hợp lý nhất vì tiết kiệm gấp 3,3 lần thời gian dựng chỉ mục (770 s so với 2.514 s) ạ."

### Câu 23. Tại sao `IVF-PQ` tụt Recall mạnh xuống 0,595 (12D) và 0,375 (24D)? Nếu đi làm thực tế thì nên chọn HNSW, IVF-Flat hay IVF-PQ?
- **Hiểu bản chất:** `IVF-PQ` nén siêu mạnh để tiết kiệm RAM (mỗi vector chỉ còn 4 byte mã). Ở 24 chiều mà cắt làm 4 khúc tức mỗi khúc 6 chiều nhưng chỉ được chọn 1 trong 256 mẫu đại diện → mất nhiều chi tiết nên sai số khoảng cách lớn.
- **Cách nói với thầy:**
  > "Dạ tại vì tụi em cấu hình `IVF-PQ` nén rất mạnh (`m = 4` đoạn, mỗi đoạn 8 bit = 256 tâm). Khi tăng lên 24 chiều, mỗi đoạn phải nén tới 6 chiều vận tốc chỉ bằng 256 tâm nên sai số lượng tử hóa tăng vọt, kéo Recall từ 0,595 xuống 0,375. Muốn tăng Recall cho `IVF-PQ` thì tăng số đoạn `m` hoặc bọc thêm tầng tinh lọc `IndexRefineFlat`. Còn nếu chọn triển khai thực tế: **ưu tiên tốc độ dưới 0,5 ms và máy dư RAM** thì chọn **HNSW**; còn muốn **cân bằng tốt nhất giữa Recall cao và tiết kiệm RAM** thì chọn **IVF-Flat** — trên PEMS-BAY 12D nó đạt Recall tới 0,997 mà dung lượng chỉ mục chỉ 66,4 MiB, nhỏ hơn HNSW tới **5,7 lần** và dựng nhanh hơn 2,8 lần ạ."

### Câu 24. Vector đồ thị `+graph 24D` tạo ra bằng cách nào? Nếu lúc đó mấy cảm biến hàng xóm bị mất tín hiệu hết thì xử lý sao?
- **Hiểu bản chất:** Thay vì chỉ nhìn tốc độ của chính 1 cảm biến (12 bước), ta ghép thêm 12 bước tốc độ trung bình (có trọng số khoảng cách) của các cảm biến hàng xóm xung quanh để biết ngữ cảnh kẹt xe lân cận. Nếu hàng xóm mất mạng hết thì lấy tạm tốc độ của chính nó đắp vào để không bị mất cửa sổ.
- **Cách nói với thầy:**
  > "Dạ tụi em đọc ma trận kề của bộ cảm biến (`adj_mx.pkl` / `adj_mx_bay.pkl`), bỏ đường chéo chính (`exclude_self=True`) rồi chuẩn hóa theo hàng sao cho tổng trọng số các láng giềng 1-hop bằng 1. Sau đó tại mỗi mốc thời gian tụi em tính trung bình có trọng số vận tốc của các cảm biến láng giềng rồi nối 12 bước đó vào sau 12 bước của chính cảm biến thành vector 24 chiều. Trong code tụi em cũng xử lý trường hợp biên: nếu tại một mốc mà toàn bộ láng giềng đều bị mất tín hiệu thì sẽ fallback về vận tốc của chính cảm biến đó để không tạo null làm vỡ cửa sổ ạ."

---

## 6. Đồ thị Hàng Xanh (GIS), Open-Meteo, OLS & Web Dashboard
*(Phụ trách: Trần Hoàng Hôn, Phạm Thành Trung, Vũ Văn Duy)*

### Câu 25. Đã không chạy hồi quy OLS, sao vẫn đưa công thức OLS vào Chương 2 và Slide 10?
- **Hiểu bản chất:** Đưa vào để chứng minh nhóm **hiểu rõ điều kiện cần để chạy OLS đúng**, và giải thích thuyết phục lý do tại sao không "chế số" hay ghép bừa mưa TP.HCM vào tốc độ Mỹ để ra một bảng $R^2$ vô nghĩa.
- **Cách nói với thầy:**
  > "Dạ tụi em đưa công thức OLS kèm **4 điều kiện đồng bộ không–thời gian** (cùng vị trí, cùng ngày tháng năm, cùng múi giờ, cùng tần suất 1 giờ) vào để làm rõ cơ sở phương pháp luận ạ. Chính 4 điều kiện này là lý do khoa học để tụi em khẳng định không ghép chéo mưa TP.HCM năm 2026 với vận tốc Mỹ năm 2012/2017 để chạy OLS giả, mà để sẵn khung mô hình chờ khi có chuỗi vận tốc thực địa tại Hàng Xanh cùng kỳ thì chạy được ngay ạ."

### Câu 26. Sao đồ thị Hàng Xanh rút gọn còn đúng 20 nút, 37 cung? Nút `HX_20` bị cảnh báo vượt 1.000 m sao không bỏ luôn cho đạt 20/20?
- **Hiểu bản chất:** Bản đồ OSM gốc có hàng trăm nút vụn ở từng hẻm nhỏ, nên phải gộp các cụm ngã tư gần nhau để chỉ giữ 20 nút giao lớn trên 6 trục chính. Nút `HX_20` hơi thò ra ngoài vòng tròn 1.000 m một chút (1.117 m), nhưng nó là đầu ra hướng về Cầu Thị Nghè — cắt đi sẽ bị cụt đường!
- **Cách nói với thầy:**
  > "Dạ mạng OSM gốc rất dày vì có cả hẻm và nhiều điểm uốn hình học, nên tụi em lọc 6 trục chính quanh Hàng Xanh rồi gộp cụm giao lộ theo ngưỡng 30 m và 65 m để giữ lại đúng **20 nút giao trọng điểm** dễ theo dõi và biểu diễn ma trận $W$ ($20 \times 20$). Còn nút biên `HX_20` ở 1.117,4 m tụi em cố ý giữ lại thay vì xóa để chạy theo điểm 20/20, vì cung một chiều `E_35` (`HX_17 → HX_20`) là lối thoát trục Xô Viết Nghệ Tĩnh về Cầu Thị Nghè — giữ lại để bảo toàn tính liên thông thực tế của hành lang phía Nam ạ."

### Câu 27. Sao ma trận $W$ của Hàng Xanh lại bất đối xứng? Hai nút `HX_14` (bậc vào = 0) và `HX_20` (bậc ra = 0) có làm lỗi chia cho 0 khi đưa vào DCRNN không?
- **Hiểu bản chất:** Đường có đoạn 1 chiều và có dải phân cách cứng nên đi từ A sang B quãng đường khác đi từ B về A → ma trận trọng số $W$ chắc chắn bất đối xứng. Còn chia cho 0 thì không bị vì đường chéo chính giữ $W_{ii} = 1$ (hoặc code có kiểm tra tổng bằng 0).
- **Cách nói với thầy:**
  > "Dạ $W$ bất đối xứng vì đồ thị Hàng Xanh có **9 cung một chiều** (như Đinh Bộ Lĩnh chỉ đi vào, Xô Viết Nghệ Tĩnh đoạn đi Cầu Sơn chỉ đi ra) và các nhánh tách dải phân cách trên Điện Biên Phủ nên đường đi ngắn nhất Dijkstra hai chiều khác nhau (vd $W[\text{HX\_01}, \text{HX\_02}] = 0{,}8987$ khác chiều ngược lại $0{,}8742$). Về hai nút cửa ngõ `HX_14` và `HX_20`, vì ma trận $W$ giữ đường chéo tự thân $W_{ii} = 1$ (và trong code chuẩn hóa ma trận kề tụi em có kiểm tra `row_sum <= 0` thì bỏ qua) nên khi tính ma trận chuyển bước $D_O^{-1}W$ sẽ không bị lỗi chia cho 0 ạ."

### Câu 28. Web Dashboard có chạy truy vấn tìm kiếm trực tiếp (live) được không hay chỉ đọc file CSV vẽ lại?
- **Hiểu bản chất:** Cứ trả lời thật thà! Dashboard đọc CSV/JSON để load nhanh, mượt và khớp 100% số báo cáo; còn nếu thầy muốn xem máy chạy thật thì mở terminal chạy script demo có sẵn.
- **Cách nói với thầy:**
  > "Dạ thưa thầy, Web Dashboard 4 trang hiện tại đọc trực tiếp các bảng kết quả CSV/JSON đã đo và bản đồ Folium để đảm bảo hiển thị mượt, tái lập đúng số liệu trong quyển báo cáo và minh bạch cả các trạng thái lỗi như `mem_limit` hay `oom`. Nếu thầy muốn xem hệ thống chạy truy vấn thật trực tiếp trên dữ liệu sạch, tụi em có chuẩn bị sẵn script `demo_gigo_query.py` và `verify_gate_a.py`, em xin phép chạy live trên terminal ngay bây giờ ạ."

---

## 7. Mấy "điểm bẫy" cần thống nhất trước khi lên bảng

1. **Lệch nhỏ giữa Báo cáo/Slide và Code về dung sai Recall (`1e-3` vs `1e-5`):**
   - Báo cáo & Slide 12 ghi dung sai tính Recall@10 là $\varepsilon = 10^{-3}$, nhưng trong `smoke_test_lsh_faiss.py` (dòng 80) code đang để `DIST_EPS = 1e-5`.
   - *Nếu thầy soi code hỏi:* Trả lời bình tĩnh: *"Dạ trong code tụi em đặt `1e-5`, tức là còn **chặt hơn gấp 100 lần** so với chuẩn `1e-3` ghi trên báo cáo nên kết quả Recall đo được thực tế còn khắt khe hơn ạ. Chỗ ghi trên báo cáo là lỗi soát văn bản, tụi em xin tiếp thu chỉnh lại cho đồng nhất."*
2. **Đo trên 3 máy khác nhau:**
   - Kịch bản 2: máy ARM 4 CPU / 3,82 GiB (Java 11).
   - Spark Tuning & ANN toàn tập (`stride=1`): VM Ubuntu 6 vCPU / 7,75→15,62 GiB (Java 17).
   - ANN mở rộng (`temporal`, 24D, IVF): Windows 16 CPU logic / 15,69 GiB (Java 17, PySpark 3.5.10).
   - *Câu đỡ chuẩn:* *"Dạ do điều kiện thiết bị qua từng giai đoạn khác nhau nên tụi em ghi minh bạch cấu hình máy ở từng thí nghiệm, và tuyệt đối **chỉ so sánh các phương pháp trong cùng một máy**, không lấy thời gian bảng này đi so với bảng khác máy ạ."*
3. **Nhớ kiểm tra thư mục Video demo:**
   - Thư mục `Nộp đồ án cuối kỳ - Nhóm 11/03 Sản phẩm/2. Video demo sản phẩm/` hiện mới chỉ có `.gitkeep` — nhớ chép file video demo vào trước khi nộp chính thức nếu có yêu cầu.
4. **Chia vai đứng trả lời (ai rành phần nào chủ động nhận câu đó):**
   - **Trần Hoàng Hôn:** 5V, kiến trúc 3 tầng, lý do chọn/tách đề tài, đồ thị Hàng Xanh (OSMnx, ma trận $W$).
   - **Nguyễn Duy Khang:** Parquet, Spark Tuning (48p, AQE, Parquet tạm), lỗi `float32`, Spark BRP-LSH ($K=1$), FAISS (HNSW, IVF-Flat, IVF-PQ) và đồ thị 24D.
   - **Phạm Thành Trung:** Kiểm toán 0.0, GIGO nội suy ≤ 3 bước, `--causal-only`/`--split-ts`, DST, IQR, Open-Meteo và 4 điều kiện OLS.
   - **Vũ Văn Duy:** Benchmark Pandas vs. PySpark (`1M–17M`), Watchdog/Peak RSS, kiểm định GIS 19/20 và demo Web Dashboard Streamlit/Folium.
