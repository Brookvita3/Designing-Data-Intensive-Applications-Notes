---
tags:
  - ddia
  - moc
  - stream-processing
  - derived-data
part: "Part III - Derived Data"
chapter: "Ch11"
status: complete
aliases:
  - Chapter 11
  - Stream Processing
related:
  - "[[DDIA - Master Index]]"
  - "[[Ch10 - Batch Processing]]"
  - "[[Ch12 - The Future of Data Systems]]"
  - "[[Ch03 - Storage and Retrieval]]"
  - "[[Ch05 - Replication]]"
  - "[[Ch09 - Consistency and Consensus]]"
---

# Chapter 11: Stream Processing

> [!important] Bức tranh toàn cảnh (The Big Picture)
> Trong [[Ch10 - Batch Processing]], dữ liệu đầu vào được giả định là **hữu hạn (bounded)** — có điểm bắt đầu và kết thúc rõ ràng. Thực tế, dữ liệu phát sinh liên tục và **vô tận (unbounded)**. **Stream Processing** thay thế việc cắt lát dữ liệu theo ngày/giờ bằng cách xử lý từng **event** ngay khi nó xảy ra. Chương 11 đi qua ba chặng lớn: **(1) Cách truyền tải & lưu trữ luồng** (từ *Direct Messaging*, *AMQP/JMS Brokers* đến *Partitioned Logs* như Kafka), **(2) Mối liên hệ sâu sắc giữa Databases và Streams** (*CDC*, *Event Sourcing*, *Immutability* & *CQRS*), và **(3) Kỹ thuật xử lý luồng** (*CEP*, *Analytics*, *Materialized Views*, lập luận về *Event Time*, *3 loại Stream Joins*, và *Fault Tolerance / Exactly-Once*).

---

## Danh sách 5 Note chuyên sâu của Chương 11

1. [[01 - Transmitting Event Streams and Messaging Systems]]
   *Từ bounded batch đến unbounded stream; khái niệm Event, Producer, Consumer, Topic; 2 câu hỏi phân loại hệ thống nhắn tin (backpressure/buffer/drop & durability); Direct messaging (UDP multicast, ZeroMQ, StatsD, Webhooks); Message brokers (AMQP/JMS) so với Databases; Load balancing vs. Fan-out (Figure 11-1); Acknowledgments, redelivery và hiện tượng reordering (Figure 11-2).*
2. [[02 - Partitioned Logs and Log-Based Message Brokers]]
   *Hạn chế phá hủy dữ liệu của AMQP/JMS; kiến trúc Partitioned Append-Only Logs (Figure 11-3, Kafka, Kinesis, DistributedLog); so sánh thô/tinh trong load balancing & head-of-line blocking; Consumer offsets giống LSN; quản lý dung lượng đĩa (ring buffer 6 TB ~ 11 giờ), consumer chậm và khả năng replay dữ liệu cũ như batch.*
3. [[03 - Databases, Change Data Capture (CDC), and Event Sourcing]]
   *Replication log là event stream; bài toán đồng bộ hệ thống và 2 lỗi chí mạng của Dual Writes (Race condition ở Figure 11-4 & Partial failure); Change Data Capture (CDC) (Figure 11-5, triggers vs. log parsing, Databus/Debezium/Maxwell/GoldenGate, initial snapshot, log compaction, API change streams); Event Sourcing (DDD, tái tạo state, khác biệt compaction, Commands vs. Events).*
4. [[04 - State, Streams, Immutability, and Stream Processing Uses]]
   *State là tích phân của Stream, Stream là đạo hàm của State (Figure 11-6, Pat Helland); lợi ích kiểm toán của immutable events; CQRS & tách biệt write log với read views; kiểm soát đồng thời & giới hạn của immutability (phân mảnh, excision/shunning); 4 nhóm ứng dụng (CEP, Stream Analytics & thuật toán xác suất, Materialized Views, Search on Streams); so sánh với Actor Model / RPC.*
5. [[05 - Time Reasoning, Stream Joins, and Fault Tolerance]]
   *Event time vs. Processing time (Figure 11-7, ẩn dụ Star Wars); straggler events & watermarks; kỹ thuật 3 timestamps cho đồng hồ client sai; 4 loại Windows (Tumbling, Hopping, Sliding, Session); 3 loại Stream Joins (Stream-Stream, Stream-Table, Table-Table) & Slowly Changing Dimensions (SCD); Fault Tolerance & Exactly-Once (Microbatching, Checkpointing, Atomic Commit, Idempotence + Fencing, Rebuilding State).*

---

## Tổng kết Chương 11 (Chapter Summary — Theo mạch sách DDIA)

Trong chương này, chúng ta đã khảo sát **Stream Processing** — phiên bản chạy liên tục trên **dữ liệu vô tận (unbounded streams)** của [[Ch10 - Batch Processing]], nơi message brokers và event logs đóng vai trò tương đương hệ thống tập tin (filesystem) trong thế giới batch:

### 1. Hai trường phái Message Brokers
- **AMQP/JMS-style Message Broker:** Giao từng tin nhắn riêng lẻ cho consumer và **xóa ngay** sau khi nhận `ack`. Phù hợp như một dạng *asynchronous RPC* (ví dụ hàng đợi tác vụ — *task queue*) khi mỗi tin nhắn xử lý nặng, thứ tự chính xác không quá quan trọng và không cần đọc lại dữ liệu cũ.
- **Log-based Message Broker (Kafka, Kinesis):** Giao toàn bộ một **partition** cho một consumer node và luôn giữ đúng thứ tự trong partition; song song hóa nhờ phân vùng; consumer theo dõi tiến độ bằng **offset**; dữ liệu lưu bền vững trên đĩa nên có thể quay lại quá khứ để *replay* bất cứ lúc nào. Cách tiếp cận này tương đồng sâu sắc với replication log ([[Ch05 - Replication]]) và log-structured storage ([[Ch03 - Storage and Retrieval]]).

### 2. Databases chính là Streams (CDC & Event Sourcing)
- Mọi thay đổi trong cơ sở dữ liệu có thể được nhìn nhận như một **changelog stream** — trích xuất thụ động ở tầng thấp qua **Change Data Capture (CDC)** hoặc thiết kế chủ động ở tầng ứng dụng qua **Event Sourcing**.
- Kết hợp với **Log Compaction**, log có thể lưu giữ toàn bộ bản sao hiện tại của dữ liệu. Nhờ vậy, ta giữ cho các hệ thống dẫn xuất (*search indexes, caches, data warehouses*) luôn đồng bộ với *system of record* mà không mắc lỗi *dual writes*, thậm chí dựng lại view mới hoàn toàn từ đầu bằng cách đọc lại log.

### 3. Mục đích xử lý, Thời gian và 3 loại Stream Joins
- **Ứng dụng chính:** Tìm mẫu chuỗi sự kiện (**CEP**), thống kê theo cửa sổ thời gian (**Stream Analytics**), duy trì góc nhìn dẫn xuất (**Materialized Views**), và tìm kiếm trên luồng (**Search on Streams**).
- **Thời gian & Cửa sổ:** Phải phân biệt rạch ròi **event time** với **processing time** để tránh sai số giả tạo khi hệ thống lag/restart, đồng thời có chiến lược xử lý **straggler events** và độ lệch đồng hồ thiết bị.
- **Ba loại Stream Joins:**
  1. **Stream-stream join:** Hai luồng sự kiện hoạt động khớp nhau trong một cửa sổ thời gian (hoặc *self-join* trên cùng một luồng).
  2. **Stream-table join:** Làm giàu luồng sự kiện bằng bản sao cục bộ của bảng dữ liệu được cập nhật liên tục qua CDC changelog.
  3. **Table-table join:** Cả hai đầu vào là changelog; mọi thay đổi ở một bên được join với trạng thái mới nhất của bên kia để duy trì *materialized view*.

### 4. Chịu lỗi và Ngữ nghĩa Exactly-Once
Vì stream chạy mãi mãi, ta không thể đợi job xong mới công bố kết quả hay hủy toàn bộ output khi sập. Các framework dùng cơ chế phục hồi hạt mịn như **microbatching**, **checkpointing**, **atomic commit** nội bộ, hoặc **idempotent writes** (kèm *fencing* và lưu offset) để đạt hiệu ứng **effectively-once**.

> [!tip] Lời khuyên thực tiễn (Practical Takeaway)
> Đừng dùng **dual writes** từ code ứng dụng để đồng bộ database với cache hay search index — hãy để **một hệ thống làm nguồn sự thật duy nhất** và dùng **CDC / log-based broker (như Kafka)** phân phối thay đổi theo đúng thứ tự. Khi xây dựng pipeline phân tích hay cảnh báo, hãy luôn thiết kế dựa trên **event time** thay vì processing time, và tận dụng **idempotence** (hoặc checkpointing/atomic commit của framework) để tái chạy an toàn khi có sự cố.

*(Trong [[Ch12 - The Future of Data Systems]] — chương cuối cùng của cuốn sách, chúng ta sẽ tổng hợp mọi ý tưởng từ Batch và Stream Processing để nhìn về kiến trúc tổng thể của các hệ thống dữ liệu tương lai, tính đúng đắn đầu-cuối (end-to-end correctness), unbundling databases, và đạo đức dữ liệu).*
