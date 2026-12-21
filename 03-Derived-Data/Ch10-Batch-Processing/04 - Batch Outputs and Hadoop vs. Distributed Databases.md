---
tags:
  - ddia
  - batch-processing
  - data-lake
  - mpp-database
  - fault-tolerance
  - borg
part: "Part III - Derived Data"
chapter: "Ch10"
status: complete
aliases:
  - Batch Outputs and Hadoop vs. Distributed Databases
  - Human Fault Tolerance
  - Sushi Principle
  - MPP Databases vs Hadoop
related:
  - "[[Ch10 - Batch Processing]]"
  - "[[02 - MapReduce and Distributed Filesystems]]"
  - "[[05 - Beyond MapReduce (Dataflow, Graphs, and High-Level APIs)]]"
  - "[[07 - Column-Oriented Storage and Compression]]"
  - "[[03 - Avro and The Merits of Schemas]]"
---

# 04 - Batch Outputs and Hadoop vs. Distributed Databases

> [!important] Core Principle (Nguyên lý cốt lõi)
> Đầu ra của batch processing thường không phải báo cáo phân tích mà là **các cấu trúc dữ liệu phái sinh bất biến** (search index, cơ sở dữ liệu key-value read-only cho ML/recommendation) được nạp hàng loạt (**bulk load**) thay vì ghi trực tiếp từng dòng vào production DB. Khi so sánh với **MPP databases**, lợi thế quyết định của Hadoop/HDFS nằm ở tính **đa dạng lưu trữ (schema-on-read / data lake)**, **đa dạng mô hình xử lý**, và khả năng **chịu lỗi ở mức từng task** được thiết kế cho môi trường datacenter dùng chung có **preemption**.

---

## 1. Đầu ra của các Batch Workflows (The Output of Batch Workflows)

Batch processing không phải OLTP (tra cứu vài bản ghi bằng index) và cũng khác với SQL analytics thuần túy (thường xuất ra báo cáo/biểu đồ cho nhà quản lý). Đầu ra của batch workflow thường là **một cấu trúc dữ liệu mới** phục vụ ứng dụng:

### Xây dựng Search Indexes
- Ứng dụng gốc của MapReduce tại Google là xây dựng chỉ mục tìm kiếm (gồm **5 đến 10 MapReduce jobs** liên tiếp; sau này Google chuyển sang hệ thống xử lý tăng dần). Ngày nay Hadoop MapReduce vẫn được dùng để build index cho **Lucene/Solr**.
- Cơ chế: Mapper phân mảnh tập tài liệu, mỗi reducer dựng file index (term dictionary + postings list) cho phân mảnh của mình (**document-partitioned index**, xem [[02 - Partitioning and Secondary Indexes]]). Vì truy vấn tìm kiếm là thao tác chỉ đọc, các file index này **bất biến (immutable)** sau khi tạo xong.
- Khi tài liệu thay đổi: có thể chạy lại toàn bộ workflow để thay thế toàn bộ file index cũ (dễ suy luận: *documents in, indexes out*), hoặc cập nhật tăng dần bằng cách ghi segment file mới và merge nền như Lucene (xem [[Ch11 - Stream Processing]]).

### Key-Value Stores làm đầu ra cho Batch Job
Batch job thường dùng để huấn luyện và tính toán kết quả cho **machine learning** (lọc spam, phát hiện bất thường, nhận dạng ảnh) và **recommendation systems** (gợi ý bạn bè, sản phẩm liên quan). Kết quả được lưu vào một database để web app tra cứu theo `user_id` hoặc `product_id`.

> [!warning] Tại sao KHÔNG ghi trực tiếp từ Mapper/Reducer vào Production Database?
> 1. **Thông lượng mạng quá chậm:** Gọi DB từng bản ghi (kể cả có batching) chậm hơn nhiều bậc so với tốc độ xử lý tuần tự của batch task.
> 2. **Đánh sập Production DB:** Hàng loạt mapper/reducer ghi đồng thời với tốc độ batch sẽ làm quá tải DB, ảnh hưởng trực tiếp tới truy vấn của người dùng thật.
> 3. **Phá vỡ đảm bảo All-or-Nothing:** MapReduce đảm bảo nếu job lỗi thì không có output; nếu job thành công thì kết quả tương đương mỗi task chạy đúng 1 lần. Ghi ra DB bên ngoài tạo **side effects** không thể che giấu khi task bị retry hoặc chạy **speculative execution**.

**Giải pháp đúng: Build file database mới ngay bên trong batch job & Bulk Load:**
- Ghi các file dữ liệu **bất biến** ra thư mục output trên HDFS, sau đó **bulk load** vào các server chỉ đọc như **Project Voldemort**, **Terrapin**, **ElephantDB**, hoặc **HBase bulk loading**.
- Vì là file chỉ đọc viết một lần, cấu trúc dữ liệu rất đơn giản (không cần **WAL**).
- Quá trình nạp vào **Voldemort**: server vẫn phục vụ các file cũ trong khi copy file mới từ HDFS về đĩa cục bộ, sau đó **chuyển đổi nguyên tử (atomically switch)** sang file mới; nếu có sự cố, dễ dàng lùi ngay về file cũ vẫn còn nguyên vẹn.

### Triết lý của Batch Process Outputs (Human Fault Tolerance)
Kế thừa triết lý Unix (đầu vào bất biến, thay thế hoàn toàn đầu ra cũ, không side effects), batch output mang lại lợi ích bảo trì vượt trội:
- **Human fault tolerance (Chịu lỗi con người):** Nếu code mới có bug làm sai dữ liệu đầu ra, chỉ cần rollback code và chạy lại job (hoặc trỏ lại thư mục output cũ). Ngược lại, trong read-write database thông thường, rollback code không xóa được dữ liệu sai đã ghi vào DB. Nguyên tắc giảm thiểu tính không thể đảo ngược (*minimizing irreversibility*) giúp phát triển Agile nhanh và an toàn hơn.
- **Tự động retry an toàn:** Nếu task chết do lỗi tạm thời, framework chạy lại task đó trên cùng input và vứt bỏ output của lần chạy lỗi.
- **Tái sử dụng & Giám sát:** Nhiều job khác nhau (kể cả job monitoring đối chiếu độ lệch với lần chạy trước) có thể cùng đọc chung một tập file đầu vào.
- **Tách biệt logic và wiring:** Định dạng nhị phân có schema như **Avro** ([[03 - Avro and The Merits of Schemas]]) và lưu trữ cột **Parquet** ([[07 - Column-Oriented Storage and Compression]]) giúp loại bỏ bước parse chuỗi văn bản thủ công (như `{print $7}` trong Unix) và hỗ trợ tiến hóa schema ([[Ch04 - Encoding and Evolution]]).

---

## 2. So sánh Hadoop với Distributed Databases (MPP)

Khi bài báo MapReduce ra đời, các thuật toán join song song thực chất đã tồn tại hơn một thập kỷ trong các **Massively Parallel Processing (MPP) databases** (như **Gamma**, **Teradata**, **Tandem NonStop SQL**). Điểm khác biệt nằm ở triết lý hệ thống: MPP tối ưu cho **SQL phân tích song song**, còn Hadoop + HDFS giống một **hệ điều hành đa năng** cho cụm máy tính.

### 1. Diversity of Storage (Đa dạng lưu trữ — Data Lake & Sushi Principle)
- **MPP databases:** Ép dữ liệu phải tuân theo mô hình chặt chẽ (quan hệ/cột) và thiết kế schema kỹ lưỡng trước khi import vào định dạng lưu trữ độc quyền (**schema-on-write**).
- **Hadoop / HDFS:** File chỉ là chuỗi byte tùy ý (bản ghi DB, văn bản, ảnh, video, cảm biến, ma trận thưa, trình tự gen). Cho phép đổ dữ liệu thô bừa bãi (**indiscriminate dumping**) vào một nơi tập trung gọi là **data lake** hoặc **enterprise data hub**, rồi mới giải mã và biến đổi khi đọc (**schema-on-read**) — còn gọi là **The Sushi Principle**: *"Raw data is better"*.
- Nhờ tách rời bước thu thập khỏi bước mô hình hóa dữ liệu giữa các team khác nhau, Hadoop thường được dùng để làm **ETL**: làm sạch và chuẩn hóa dữ liệu thô trước khi nạp vào MPP data warehouse.

### 2. Diversity of Processing Models (Đa dạng mô hình xử lý)
- MPP là phần mềm nguyên khối (monolithic) tích hợp chặt lưu trữ, query planner, scheduler và execution nên đạt hiệu năng rất cao cho SQL (và các công cụ BI như Tableau).
- Tuy nhiên, nhiều bài toán không thể biểu diễn tự nhiên bằng SQL: feature engineering cho ML, mô hình dịch máy NLP, phát hiện gian lận, xếp hạng tìm kiếm, phân tích ảnh.
- Hadoop cho phép chạy **nhiều mô hình xử lý khác nhau trên cùng một cụm dùng chung (shared-use cluster)** truy cập chung tập file HDFS — từ SQL (**Hive**, **Impala**), batch code (**MapReduce**, Spark) đến OLTP truy cập ngẫu nhiên (**HBase**) — mà không phải di chuyển dữ liệu qua lại giữa nhiều hệ thống tách biệt.

### 3. Designing for Frequent Faults (Thiết kế cho lỗi thường xuyên & Borg Preemption)
- **MPP databases:** Giữ tối đa dữ liệu trong **RAM** (ví dụ hash join) để tránh đọc đĩa; nếu một node crash giữa chừng, MPP **hủy (abort) toàn bộ query** và chạy lại từ đầu (chấp nhận được vì query chỉ mất vài giây đến vài phút).
- **MapReduce:** Ghi dữ liệu xuống đĩa rất tích cực (một phần vì dữ liệu quá lớn so với RAM, một phần để chịu lỗi) và **retry ở mức từng task** mà không hủy cả job.
- **Lý do lịch sử thực sự đằng sau thiết kế của MapReduce:** Không phải vì phần cứng quá rởm, mà vì **kiến trúc mixed-use datacenter của Google (Borg)**:
  - Dịch vụ production (ưu tiên cao) và batch job (ưu tiên thấp) chạy chung trên cùng máy vật lý để tối ưu mức sử dụng tài nguyên (**overcommitting**).
  - Khi tiến trình ưu tiên cao cần thêm CPU/RAM, tiến trình ưu tiên thấp có thể bị **chấm dứt ngang (preempted)** bất cứ lúc nào — batch job chỉ "nhặt phần thừa dưới gầm bàn".
  - Tại Google, một MapReduce task chạy trong **1 giờ** có khoảng **5% xác suất bị preempt** (cao hơn **hơn 10 lần** tỷ lệ lỗi phần cứng/reboot). Với mức đó, một job có **100 task** chạy **10 phút** sẽ có xác suất **hơn 50%** gặp ít nhất 1 task bị kill.
  - Ở các trình lập lịch mã nguồn mở: **YARN CapacityScheduler** có hỗ trợ preemption theo hàng đợi, nhưng tại thời điểm sách viết, **YARN**, **Mesos**, và **Kubernetes** chưa hỗ trợ preemption theo độ ưu tiên tổng quát như Borg — do đó trong môi trường ít bị kill ngang, sự thận trọng ghi đĩa liên tục của MapReduce trở nên quá chậm chạp.
