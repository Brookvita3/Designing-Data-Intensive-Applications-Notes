---
tags:
  - ddia
  - derived-data
  - data-integration
  - batch-processing
  - stream-processing
  - lambda-architecture
part: "Part III - Derived Data"
chapter: "Ch12"
status: complete
---

# 01 - Data Integration (Tích hợp dữ liệu)

Trong suốt các chương trước của DDIA, một chủ đề lặp đi lặp lại là: **với mọi bài toán, luôn có nhiều giải pháp với những đánh đổi (trade-offs) khác nhau** (như log-structured storage, B-tree, column-oriented storage ở [[Ch03 - Storage and Retrieval]]; hay single-leader, multi-leader, leaderless replication ở [[Ch05 - Replication]]). Không có một phần mềm "vạn năng" nào phù hợp với mọi mẫu truy cập (access pattern) — việc cố nhồi nhét mọi thứ vào một công cụ duy nhất gần như chắc chắn sẽ dẫn đến chất lượng kém. Vì vậy, trong các ứng dụng phức tạp, ta tất yếu phải **kết hợp nhiều công cụ chuyên biệt lại với nhau**.

---

## 1. Combining Specialized Tools by Deriving Data (Kết hợp công cụ chuyên biệt bằng dữ liệu dẫn xuất)

Ví dụ kinh điển là kết hợp một **OLTP database** (như PostgreSQL) với một **full-text search index** chuyên biệt (như Elasticsearch): dù một số DB có sẵn tính năng full-text search đủ cho bài toán đơn giản, các nhu cầu tìm kiếm phức tạp đòi hỏi công cụ truy xuất thông tin chuyên dụng; ngược lại, search index lại không phù hợp làm *system of record* bền vững.

Khi nhìn rộng ra luồng dữ liệu (dataflow) của cả một tổ chức, một tập dữ liệu gốc thường phải được duy trì ở nhiều dạng biểu diễn khác nhau:
- Cơ sở dữ liệu OLTP (system of record).
- Full-text search index.
- Hệ thống phân tích (data warehouse, hệ thống [[Ch10 - Batch Processing|batch]] và [[Ch11 - Stream Processing|stream processing]]).
- Caches hoặc các bản ghi phi chuẩn hóa (denormalized objects) phục vụ UI.
- Hệ thống machine learning, phân loại, xếp hạng, gợi ý (recommendation).
- Hệ thống gửi thông báo (notifications) dựa trên thay đổi dữ liệu.

### Reasoning about dataflows (Tư duy rõ ràng về luồng dữ liệu)
Khi nhiều bản sao của cùng một dữ liệu tồn tại trên nhiều hệ thống lưu trữ, ta phải xác định rạch ròi **đâu là dữ liệu gốc (input) và đâu là dữ liệu dẫn xuất (derived output)**:
- **Nguyên tắc nguồn đơn (Single source of truth):** Dữ liệu được ghi lần đầu vào *system of record* (ví dụ: OLTP DB). Mọi thay đổi được thu thập qua **Change Data Capture (CDC)** hoặc **event sourcing log**, rồi áp dụng lên search index theo **đúng thứ tự đó**. Nếu CDC là con đường *duy nhất* cập nhật search index, ta có thể tin tưởng rằng index hoàn toàn dẫn xuất và nhất quán với DB gốc (trừ khi có bug phần mềm).
- **Tránh Dual Writes:** Nếu cho phép ứng dụng ghi trực tiếp đồng thời vào cả DB và search index, hai client ghi xung đột đồng thời có thể bị hai hệ thống xử lý theo hai thứ tự khác nhau, dẫn đến bất nhất vĩnh viễn (không có bên nào đứng ra chốt thứ tự).
- **Liên hệ với State Machine Replication:** Dồn mọi input qua một hệ thống duy nhất quyết định **thứ tự toàn phần (total order)** của mọi lệnh ghi chính là ứng dụng của [[Ch09 - Consistency and Consensus|Total Order Broadcast / State Machine Replication]]. Cập nhật dữ liệu dẫn xuất từ event log thường có thể thiết kế **tất định (deterministic)** và **lũy đẳng (idempotent)**, giúp khôi phục sau sự cố rất dễ dàng.

### Derived data versus distributed transactions (Dữ liệu dẫn xuất vs. Giao dịch phân tán)
Về mặt trừu tượng, cả hai đều giải quyết cùng một mục tiêu (giữ các hệ thống dữ liệu nhất quán với nhau) bằng hai cơ chế khác nhau:

| Tiêu chí | Distributed Transactions (2PC / XA) | Log-based Derived Data (CDC / Event Sourcing) |
| :--- | :--- | :--- |
| **Cách chốt thứ tự ghi** | Dùng **locks** để loại trừ lẫn nhau (Two-Phase Locking - 2PL). | Dùng **event log** để áp đặt thứ tự ghi. |
| **Cơ chế áp dụng thay đổi** | **Atomic commit** đảm bảo hiệu lực *exactly-once*. | **Deterministic retry + idempotence** (thử lại tất định và lũy đẳng). |
| **Tính kịp thời (Timeliness)** | Thường cung cấp **linearizability** (hỗ trợ *reading your own writes*). | Cập nhật **bất đồng bộ (asynchronous)** nên mặc định không có linearizability. |
| **Khả năng chịu lỗi & hiệu năng** | **XA** có hiệu năng và khả năng chịu lỗi kém, dễ khuếch đại lỗi cục bộ thành lỗi toàn hệ thống. | Cô lập lỗi cục bộ tốt, chịu lỗi cao, phù hợp tích hợp đa công nghệ. |

> [!important] Quan điểm thiết kế của Kleppmann
> Do thiếu giao thức giao dịch phân tán tốt được hỗ trợ rộng rãi, **log-based derived data** là hướng đi triển vọng nhất để tích hợp các hệ thống dữ liệu khác nhau. Tuy nhiên, không nên bắt người dùng chấp nhận mù quáng *"eventual consistency is inevitable—suck it up"*; ta vẫn cần các cơ chế xây dựng cam kết mạnh hơn (như *reading your own writes* hoặc đảm bảo integrity) trên nền hệ thống bất đồng bộ.

### The limits of total ordering (Giới hạn của thứ tự toàn phần)
Với hệ thống đủ nhỏ, việc tạo một event log có thứ tự toàn phần (như single-leader replication) là hoàn toàn khả thi. Nhưng khi mở rộng quy mô và độ phức tạp, 4 giới hạn xuất hiện:
1. **Thông lượng vượt quá một máy:** Khi throughput vượt quá khả năng của một leader node duy nhất, log phải chia thành nhiều **partitioned logs** ([[Ch06 - Partitioning]]). Thứ tự giữa các sự kiện nằm trên hai partition khác nhau trở nên **mơ hồ (ambiguous)**.
2. **Đa trung tâm dữ liệu (Multi-datacenter):** Để chịu lỗi mất cả datacenter, các hệ thống thường đặt leader riêng ở mỗi datacenter ([[Ch05 - Replication|Multi-Leader Replication]]) vì đồng bộ xuyên lục địa quá chậm. Sự kiện phát sinh ở hai datacenter khác nhau không có thứ tự xác định.
3. **Kiến trúc Microservices:** Mỗi service quản lý durable state độc lập và không chia sẻ state với nhau. Hai sự kiện phát sinh ở hai service khác nhau không có thứ tự xác định.
4. **Client có trạng thái cục bộ / hoạt động offline:** Client cập nhật state ngay lập tức trên thiết bị mà không chờ server xác nhận (offline-capable apps). Client và server rất dễ nhìn thấy sự kiện theo các thứ tự khác nhau.

Về mặt hình thức, quyết định thứ tự toàn phần của sự kiện chính là **Total Order Broadcast**, tương đương toán học với **Consensus** ([[Ch09 - Consistency and Consensus]]). Hầu hết thuật toán consensus hiện nay đều giả định thông lượng của *một node đơn* đủ xử lý toàn bộ luồng sự kiện — thiết kế thuật toán consensus vượt qua giới hạn throughput của một node và hoạt động tốt trên quy mô địa lý rộng vẫn là bài toán nghiên cứu mở.

### Ordering events to capture causality (Sắp thứ tự sự kiện để nắm bắt quan hệ nhân quả)
Khi hai sự kiện **không** có liên hệ nhân quả (concurrent), thứ tự tùy ý giữa chúng không gây hại. Các cập nhật trên cùng một đối tượng có thể dễ dàng gom vào cùng một partition theo object ID. Nhưng quan hệ nhân quả (causality) đôi khi xuất hiện một cách tinh vi xuyên qua nhiều thực thể:
- **Ví dụ mạng xã hội:** Hai người dùng vừa chia tay. Người A hủy kết bạn (unfriend) với người B, rồi gửi tin nhắn cho các bạn còn lại nói xấu người B. Ý định của A là B không được thấy tin nhắn đó. Nhưng nếu danh sách bạn bè và tin nhắn lưu ở hai nơi khác nhau, quan hệ nhân quả giữa sự kiện `unfriend` và `message-send` có thể bị mất. Dịch vụ gửi thông báo (vốn là phép *join* giữa tin nhắn và danh sách bạn bè) có thể xử lý `message-send` trước `unfriend`, và gửi nhầm thông báo cho người yêu cũ B!

Ba hướng tiếp cận khởi đầu cho bài toán này (vẫn chưa có câu trả lời đơn giản hoàn hảo):
1. **Logical timestamps (Lamport timestamps):** Cho phép tạo thứ tự toàn phần mà không cần điều phối đồng bộ, nhưng bên nhận phải tự xử lý các sự kiện đến sai thứ tự và phải truyền kèm metadata.
2. **Ghi log trạng thái đã đọc:** Nếu ghi nhận một sự kiện lưu lại trạng thái mà người dùng đã thấy trước khi ra quyết định (kèm unique ID), các sự kiện sau có thể tham chiếu tới ID đó để lưu vết quan hệ nhân quả (xem thêm *"Reads are events too"* ở Note 02).
3. **Thuật toán giải quyết xung đột (Conflict resolution):** Hữu ích để hội tụ trạng thái (state), nhưng **vô dụng** nếu hành động đã gây ra *tác dụng phụ bên ngoài (external side effects)* như đã lỡ gửi email/notification cho người dùng.

---

## 2. Batch and Stream Processing (Xử lý theo lô và Xử lý luồng)

Mục tiêu của tích hợp dữ liệu là đưa dữ liệu về **đúng định dạng tại đúng nơi cần thiết** thông qua các bước: tiêu thụ input, biến đổi (transform), join, lọc (filter), tổng hợp (aggregate), huấn luyện model, đánh giá và ghi ra output (search index, materialized view, recommendation, aggregate metrics).

Sự khác biệt nền tảng giữa [[Ch10 - Batch Processing|Batch]] và [[Ch11 - Stream Processing|Stream processing]] là stream processor chạy trên tập dữ liệu **không có điểm dừng (unbounded)**, còn batch chạy trên tập dữ liệu **hữu hạn đã biết kích thước**. Tuy nhiên, ranh giới triển khai đang mờ dần:
- **Spark** chạy stream processing trên nền batch engine bằng cách cắt luồng thành các **microbatch** (có thể kém hiệu quả với *hopping* hoặc *sliding windows*).
- **Apache Flink** chạy batch processing trên nền stream processing engine.

### Maintaining derived state (Duy trì trạng thái dẫn xuất)
- Batch processing mang đậm tính chất **lập trình hàm (functional)**: khuyến khích các hàm thuần túy, tất định (*deterministic, pure functions*), input bất biến (*immutable*), output chỉ nối thêm (*append-only*), không có tác dụng phụ ngoài output tường minh. Stream processing mở rộng mô hình này bằng cách cho phép quản lý **trạng thái chịu lỗi (managed, fault-tolerant state)**.
- **Tại sao nên cập nhật bất đồng bộ?** Về lý thuyết, dữ liệu dẫn xuất có thể cập nhật đồng bộ (như RDBMS cập nhật secondary index trong cùng transaction). Nhưng **tính bất đồng bộ (asynchrony)** mới là yếu tố giúp hệ thống event-log bền bỉ: lỗi ở một nhánh được cô lập cục bộ, không giống distributed transaction hễ một bên lỗi là abort và lan truyền sự cố ra toàn hệ thống. Với hệ thống phân vùng có secondary index (term-partitioned hoặc document-partitioned), cập nhật index bất đồng bộ cũng là cách mở rộng quy mô và chịu lỗi tốt nhất.

### Reprocessing data for application evolution (Tái xử lý dữ liệu để tiến hóa ứng dụng)
- **Stream processing** đưa thay đổi mới vào derived view với độ trễ thấp.
- **Batch processing** tái xử lý (reprocess) lượng lớn dữ liệu lịch sử để tạo ra các view hoàn toàn mới.
- **Tiến hóa schema triệt để:** Nếu không có reprocessing, [[Ch04 - Encoding and Evolution|schema evolution]] bị giới hạn ở các thay đổi đơn giản (như thêm field tùy chọn). Với reprocessing, ta có thể tái cấu trúc toàn bộ dữ liệu sang mô hình hoàn toàn khác, duy trì song song view cũ và view mới trên cùng dữ liệu gốc, chuyển dần từng nhóm nhỏ người dùng sang view mới (canary/gradual rollout), và dễ dàng quay lui (reversible) nếu có lỗi.

> [!important] Ẩn dụ: Schema Migration trên đường sắt thế kỷ 19
> Đầu thế kỷ 19 tại Anh, các tuyến đường sắt dùng nhiều khổ đường ray (gauge) khác nhau khiến tàu không thể chạy liên thông. Sau khi chuẩn hóa một khổ ray chung năm 1846, để nâng cấp mà không phải đóng cửa tuyến đường hàng tháng trời, người ta lắp thêm **thanh ray thứ ba (dual/mixed gauge)** để tàu cả hai khổ chạy song song trong nhiều năm, rồi mới tháo bỏ thanh ray cũ. Tuy vậy, việc chuyển đổi vẫn rất tốn kém — đó là lý do đến nay hệ thống tàu BART ở vùng Vịnh San Francisco vẫn dùng khổ ray khác phần lớn nước Mỹ.

### The Lambda Architecture (Kiến trúc Lambda)
Đề xuất bởi Nathan Marz: ghi mọi dữ liệu đến dưới dạng sự kiện bất biến (immutable append-only) và chạy **hai hệ thống song song**:
1. **Speed layer (Stream processor, ví dụ Storm):** Tiêu thụ sự kiện nhanh chóng để xuất ra view *gần đúng (approximate)* với độ trễ thấp.
2. **Batch layer (Batch processor, ví dụ Hadoop MapReduce):** Chạy sau trên cùng tập sự kiện đó với thuật toán chính xác nhưng chậm hơn để xuất ra view *chuẩn xác*, sửa sai cho speed layer.

**3 nhược điểm thực tế của Lambda Architecture:**
1. **Bảo trì gấp đôi logic & vận hành:** Phải viết, debug, tối ưu và vận hành cùng một nghiệp vụ trên *hai* framework khác nhau (dù có thư viện trừu tượng hóa như **Summingbird**, độ phức tạp vận hành hai hệ thống vẫn còn nguyên).
2. **Phức tạp khi gộp (merge) hai output:** Dễ nếu chỉ là tổng hợp đơn giản trên *tumbling window*, nhưng rất khó nếu có *join*, *sessionization*, hoặc output không phải time-series.
3. **Chi phí tái xử lý toàn bộ lịch sử:** Chạy lại từ đầu quá đắt trên dữ liệu lớn, nên batch layer thường phải chạy *incremental batches* (ví dụ mỗi giờ một lần). Điều này kéo theo các bài toán về straggler và window vắt qua ranh giới batch — khiến batch layer phức tạp chẳng kém gì streaming layer.

### Unifying batch and stream processing (Hợp nhất Batch và Stream trong một hệ thống)
Các công cụ hiện đại cho phép hưởng lợi ích của Lambda Architecture mà **chỉ cần một hệ thống duy nhất**, nhờ 3 năng lực cốt lõi:
1. **Khả năng phát lại sự kiện lịch sử (Replay):** Đọc dữ liệu cũ qua cùng một processing engine xử lý luồng sự kiện mới (ví dụ: log-based message broker hỗ trợ replay, hoặc stream processor đọc từ HDFS).
2. **Ngữ nghĩa Exactly-once:** Đảm bảo kết quả cuối cùng hệt như không hề có sự cố xảy ra (loại bỏ output dở dang của các task bị lỗi).
3. **Windowing theo Event Time (không phải Processing Time):** Vì *processing time* trở nên vô nghĩa khi tái xử lý dữ liệu lịch sử (ví dụ: **Apache Beam** cung cấp API thống nhất chạy trên **Apache Flink** hoặc **Google Cloud Dataflow**).
