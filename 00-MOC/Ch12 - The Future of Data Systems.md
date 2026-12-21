---
tags:
  - ddia
  - moc
  - derived-data
  - future-data-systems
  - dataflow
  - correctness
  - ethics
part: "Part III - Derived Data"
chapter: "Ch12"
status: complete
aliases:
  - Chapter 12
  - The Future of Data Systems
related:
  - "[[DDIA - Master Index]]"
  - "[[Ch07 - Transactions]]"
  - "[[Ch09 - Consistency and Consensus]]"
  - "[[Ch10 - Batch Processing]]"
  - "[[Ch11 - Stream Processing]]"
---

# Chapter 12: The Future of Data Systems

> [!important] Bức tranh toàn cảnh (The Big Picture)
> Chương 12 khép lại toàn bộ cuốn DDIA bằng cách chuyển góc nhìn từ *"hệ thống hiện tại hoạt động ra sao"* sang *"hệ thống tương lai nên được thiết kế như thế nào"* để thực sự **tin cậy (reliable), mở rộng (scalable), dễ bảo trì (maintainable), đúng đắn (correct)** và **có ích cho nhân loại**. Thay vì kỳ vọng một cơ sở dữ liệu vạn năng giải quyết mọi bài toán, Martin Kleppmann đề xuất kiến trúc **tháo rời cơ sở dữ liệu (unbundled databases)** kết nối qua **luồng dữ liệu bất đồng bộ (event-based dataflow)**, tách bạch **tính kịp thời (timeliness)** khỏi **tính toàn vẹn (integrity)** để đạt sự đúng đắn đầu-cuối mà không cần trả giá đắt cho giao dịch phân tán, đồng thời đặt ra trách nhiệm đạo đức của kỹ sư dữ liệu trước quyền riêng tư và các thuật toán tác động đến đời sống con người.

---

## Danh sách 4 Note chuyên sâu của Chương 12

1. [[01 - Data Integration (Tích hợp dữ liệu)]]
   *Kết hợp công cụ chuyên biệt qua dữ liệu dẫn xuất (CDC / event sourcing thay cho dual writes); so sánh Derived Data vs. Distributed Transactions (XA); 4 giới hạn của Total Ordering & bài toán nắm bắt quan hệ nhân quả (ví dụ hủy kết bạn); Batch vs. Stream (Spark microbatch vs. Flink), tái xử lý tiến hóa schema (ẩn dụ đường sắt thế kỷ 19), Lambda Architecture & 3 nhược điểm, và hợp nhất Batch + Stream (replay, exactly-once, event-time windowing).*
2. [[02 - Unbundling Databases and Dataflow Applications]]
   *Triết lý Unix vs. RDBMS; `CREATE INDEX` như snapshot + backlog + stream; Federated databases (unifying reads) vs. Unbundled databases (unifying writes); lợi ích loose coupling ở 2 cấp độ (hệ thống & tổ chức); "Database inside-out" & separation of Church and state; so sánh Dataflow vs. Microservices RPC (tỷ giá tiền tệ); `write path` vs. `read path` (Figure 12-1), dịch chuyển ranh giới bằng cache/materialized view; kéo dài write path tới client offline-first (SSE/WebSockets); Reads are events too & multi-partition processing.*
3. [[03 - Aiming for Correctness (End-to-End, Constraints, Integrity, Auditing)]]
   *Lập luận đầu-cuối (End-to-End Argument 1984) cho duplicate suppression, checksum và mã hóa (Example 12-1 & 12-2 với `UNIQUE (request_id)`); thực thi uniqueness constraint qua partitioned log & xử lý chuyển tiền đa phân vùng không cần atomic commit; tách bạch **Timeliness** (eventual consistency) vs. **Integrity** (perpetual inconsistency); nới lỏng ràng buộc + compensating transactions ("apologies"); Coordination-avoiding data systems; "Trust, but Verify" — lỗi phần cứng (Rowhammer), bug DB (MySQL, PostgreSQL), auditing (HDFS/S3, restore backup), event sourcing & time-travel debugging, Merkle trees & Certificate Transparency.*
4. [[04 - Doing the Right Thing (Ethics, Analytics, and Privacy)]]
   *Trách nhiệm đạo đức của kỹ sư dữ liệu; Predictive analytics: "algorithmic prison", thiên kiến & proxy features ("money laundering for bias"), trách nhiệm giải trình & xác suất cá nhân, vòng lặp phản hồi (echo chambers, điểm tín dụng & thất nghiệp) + systems thinking; Privacy & Tracking: thí nghiệm tư duy "Surveillance", IoT, sự đồng thuận giả tạo & hiệu ứng mạng, quyền riêng tư như decision right, dữ liệu là "toxic asset" / "hazardous material", bài học ô nhiễm Cách mạng Công nghiệp (trích dẫn Bruce Schneier), giới hạn luật pháp & chuyển dịch văn hóa (xóa dữ liệu, kiểm soát truy cập bằng mật mã).*

---

## Tổng kết Chương 12 (Chapter Summary — Theo mạch sách DDIA)

Trong chương cuối này, chúng ta đã tổng hợp các nền tảng của toàn bộ cuốn sách để định hình cách thiết kế hệ thống dữ liệu tốt hơn trong tương lai:

### 1. Data Integration & Unbundling Databases
- Không có một phần mềm lưu trữ đơn lẻ nào phục vụ tốt mọi mẫu truy cập; ứng dụng thực tế buộc phải kết hợp nhiều công cụ chuyên biệt.
- Giải pháp bền vững cho tích hợp dữ liệu là chỉ định **system of record** và dùng **batch processing + event streams** để dẫn xuất dữ liệu sang các hệ thống khác (search index, materialized view, ML model, cache).
- Cách làm bất đồng bộ và kết hợp lỏng (loose coupling) giúp cô lập lỗi cục bộ thay vì lan truyền sự cố như distributed transactions, đồng thời cho phép **tái xử lý (reprocess)** dữ liệu lịch sử để tiến hóa ứng dụng hoặc sửa lỗi.
- Mô hình này chính là **tháo rời cơ sở dữ liệu (unbundling databases)**: tách các thành phần bên trong một DB truyền thống thành các công cụ nhỏ kiểu Unix giao tiếp qua event log. Trạng thái dẫn xuất có thể tiếp tục được quan sát bởi các tầng sau — thậm chí kéo dài `write path` tới tận thiết bị người dùng cuối để cập nhật UI thời gian thực và hỗ trợ **offline-first**.

### 2. Aiming for Correctness & Coordination-Avoiding Systems
- **Tính toàn vẹn (Integrity)** quan trọng hơn **tính kịp thời (Timeliness)**: trễ cập nhật là tạm thời, nhưng sai lệch/mất dữ liệu là vĩnh viễn.
- Hệ thống dataflow bất đồng bộ có thể bảo đảm integrity mạnh mẽ ở quy mô lớn mà không cần atomic commit nhờ: (1) gói lệnh ghi thành **một message đơn nguyên tử**, (2) **hàm dẫn xuất tất định**, (3) **request ID đầu-cuối** để khử trùng lặp/lũy đẳng, và (4) **event log bất biến** cho phép tái xử lý.
- Ràng buộc duy nhất chặt đòi hỏi đồng thuận (consensus) trên từng partition, nhưng nhiều nghiệp vụ thực tế chấp nhận kiểm tra bất đồng bộ hoặc **nới lỏng ràng buộc** kèm quy trình bù trừ ("lời xin lỗi"). Nhờ tránh điều phối đồng bộ ở phần lớn đường chạy, hệ thống đạt hiệu năng và độ chịu lỗi cao ngay cả khi phân tán đa trung tâm dữ liệu.
- Vì phần cứng (bit-flip, Rowhammer) và phần mềm (kể cả DB lớn) đều có thể lỗi, ta cần văn hóa **"Tin tưởng, nhưng phải Kiểm chứng" (Trust, but Verify)**: liên tục **auditing** tính toàn vẹn đầu-cuối và định kỳ kiểm thử khôi phục backup.

### 3. Doing the Right Thing
- Dữ liệu không chỉ là các byte trừu tượng mà gắn liền với **con người**. Phân tích dự đoán có thể tạo ra "nhà tù thuật toán", khuếch đại thiên kiến lịch sử, thiếu trách nhiệm giải trình và tạo vòng lặp phản hồi bất công.
- Theo dõi hành vi vì mục tiêu quảng cáo biến người dùng thành nguồn cung cấp dữ liệu cho hạ tầng **giám sát**, tước đi quyền tự quyết (privacy) và tích tụ "tài sản độc hại" dễ bị rò rỉ hoặc lạm dụng quyền lực.
- Kỹ sư xây dựng hệ thống dữ liệu mang trách nhiệm trực tiếp trong việc hướng công nghệ tới một thế giới tôn trọng **nhân phẩm, quyền tự chủ và công bằng** cho con người.

> [!tip] Lời khuyên thực tiễn (Practical Takeaway)
> Nếu một cơ sở dữ liệu đơn lẻ đáp ứng đủ nhu cầu, hãy dùng nó để giữ kiến trúc gọn nhẹ; chỉ khi cần kết hợp nhiều công cụ chuyên biệt, hãy dẫn xuất dữ liệu bất đồng bộ qua **event log có thứ tự + consumer lũy đẳng với `request_id` đầu-cuối** thay vì dual writes hay XA transactions, luôn thiết kế cơ chế **auditing** kiểm chứng toàn vẹn, và chỉ thu thập/lưu giữ dữ liệu cá nhân ở mức tối thiểu cần thiết với sự tôn trọng quyền tự quyết của người dùng.

---

Quay lại mục lục chính: [[DDIA - Master Index]]
