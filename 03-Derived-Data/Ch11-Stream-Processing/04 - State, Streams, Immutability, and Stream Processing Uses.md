---
tags:
  - ddia
  - derived-data
  - stream-processing
  - immutability
  - cqrs
  - cep
part: "Part III - Derived Data"
chapter: "Ch11"
status: complete
aliases:
  - State and Streams
  - Immutability
  - CQRS
  - Complex Event Processing
  - Stream Analytics
related:
  - "[[Ch11 - Stream Processing]]"
  - "[[03 - Databases, Change Data Capture (CDC), and Event Sourcing]]"
  - "[[05 - Time Reasoning, Stream Joins, and Fault Tolerance]]"
  - "[[Ch01 - Reliable, Scalable, Maintainable]]"
  - "[[Ch07 - Transactions]]"
  - "[[Ch10 - Batch Processing]]"
---

# 04 - State, Streams, Immutability, and Stream Processing Uses

> [!important] Core Principle (Nguyên lý cốt lõi)
> Trạng thái có thể thay đổi (*mutable state*) trong cơ sở dữ liệu và nhật ký bất biến (*append-only log of immutable events*) không hề mâu thuẫn mà là **hai mặt của cùng một đồng xu**: trạng thái hiện tại là **tích phân** của luồng sự kiện theo thời gian, còn luồng thay đổi là **đạo hàm** của trạng thái. Việc tách bạch nguồn sự thật bất biến (*event log*) khỏi các góc nhìn tối ưu cho việc đọc (*read-optimized views / CQRS*) mở ra khả năng tiến hóa hệ thống linh hoạt và là nền tảng cho các ứng dụng xử lý luồng như CEP, Stream Analytics, Materialized Views và Search on Streams.

---

## 1. State, Streams và Immutability

Mọi trạng thái thay đổi (số ghế còn trống, số dư tài khoản, biểu đồ response time) đều là kết quả tích lũy của một chuỗi các sự kiện đã xảy ra theo thời gian.

![[fig-11-06.png]]
*Figure 11-6: Mối quan hệ toán học giữa trạng thái hiện tại của ứng dụng và luồng sự kiện.*

**Guided Walkthrough (Figure 11-6):**
- Công thức bên trái: $state(now) = \int_{t=0}^{now} stream(t)\,dt$ — Trạng thái ứng dụng tại thời điểm hiện tại (`now`) chính là **tích phân** của luồng sự kiện từ lúc khởi đầu (`t = 0`) đến `now`.
- Công thức bên phải: $stream(t) = \frac{d\,state(t)}{dt}$ — Luồng sự kiện thay đổi tại thời điểm `t` chính là **đạo hàm** của trạng thái theo thời gian (dù phép ẩn dụ toán học này có giới hạn, ví dụ đạo hàm bậc hai của trạng thái không có nhiều ý nghĩa).

Như **Pat Helland** đã đúc kết:
> *"The truth is the log. The database is a cache of a subset of the log."* (Sự thật nằm ở log. Cơ sở dữ liệu chỉ là một bộ nhớ đệm lưu giữ phiên bản mới nhất của một tập con dữ liệu từ log đó.)

### Lợi ích của Immutable Events
- **Khả năng kiểm toán & khôi phục lỗi (Auditability & Recovery):** Giống nguyên tắc kế toán tài chính hàng thế kỷ nay dùng sổ cái chỉ ghi thêm (*append-only ledger*): khi sai sót xảy ra, kế toán không tẩy xóa giao dịch cũ mà ghi thêm một giao dịch bù trừ (*compensating transaction*). Nếu deploy code lỗi ghi hỏng dữ liệu, có log bất biến giúp chẩn đoán nguyên nhân và khôi phục dễ dàng hơn nhiều so với ghi đè phá hủy.
- **Lưu giữ ngữ nghĩa phong phú hơn:** Nếu người dùng thêm món hàng vào giỏ rồi xóa đi, một database xóa trực tiếp sẽ mất dấu vết. Event log vẫn lưu cả hai sự kiện, giúp bộ phận phân tích biết khách hàng từng cân nhắc món hàng đó trước khi đổi ý.

### Tách biệt Read Views từ cùng Event Log (CQRS)
Từ một event log duy nhất, ta có thể dẫn xuất ra nhiều góc nhìn (*read-optimized views*) khác nhau: ví dụ **Druid** nạp trực tiếp từ Kafka, **Pistachio** dùng Kafka làm commit log, **Kafka Connect sinks** xuất dữ liệu ra nhiều DB/index khác nhau.
- **Linh hoạt khi tiến hóa hệ thống:** Muốn thêm tính năng mới cần cấu trúc dữ liệu mới, chỉ cần dựng một read view mới chạy song song với hệ thống cũ từ event log mà không cần làm *schema migration* phức tạp; khi hệ thống cũ hết dùng thì tắt đi.
- **CQRS (Command Query Responsibility Segregation):** Phá bỏ ngộ nhận truyền thống rằng dữ liệu phải được ghi và đọc ở cùng một định dạng. Khi tách riêng write-optimized event log và read-optimized views, tranh luận về chuẩn hóa (*normalization*) hay phi chuẩn hóa (*denormalization*) trở nên không còn gay gắt — ta hoàn toàn có thể **phi chuẩn hóa** mạnh mẽ ở read view (như *Twitter home timelines* nhân bản tweet vào hộp thư từng follower) vì đã có quy trình dịch từ event log đảm bảo tính nhất quán.

### Kiểm soát đồng thời (Concurrency Control) và Giới hạn của Immutability
- **Nhược điểm bất đồng bộ:** Người dùng ghi vào log rồi đọc ngay từ read view có thể chưa thấy dữ liệu mới (*replication lag* — [[Ch05 - Replication]]). Có thể khắc phục bằng cách cập nhật đồng bộ trong một transaction, hoặc dùng cơ chế linearizable storage trên total order broadcast ([[Ch09 - Consistency and Consensus]]).
- **Đơn giản hóa giao dịch đa đối tượng:** Một hành động người dùng thay vì phải sửa nhiều bảng bằng multi-object transaction, nay chỉ cần **append một event tự chứa nguyên tử** vào log. Nếu event log và state được phân vùng (*partition*) giống nhau, một consumer **đơn luồng (single-threaded)** xử lý tuần tự từng event trong partition mà **không cần lock hay concurrency control** cho lệnh ghi (giống *Actual Serial Execution* ở [[Ch07 - Transactions]]).
- **Giới hạn của Immutability:**
  1. **Chi phí lưu trữ & phân mảnh:** Với workload ít thêm mới mà **update/delete liên tục trên tập dữ liệu nhỏ**, lịch sử bất biến sẽ phình to quá mức, gây phân mảnh và phụ thuộc nặng vào hiệu năng của *compaction* và *garbage collection*.
  2. **Yêu cầu xóa dữ liệu thực sự:** Do luật bảo vệ quyền riêng tư (xóa thông tin cá nhân khi đóng tài khoản) hoặc rò rỉ dữ liệu nhạy cảm, ta không thể chỉ append thêm event "đã xóa" mà phải **viết lại lịch sử** để dữ liệu như chưa từng tồn tại (ví dụ: **excision** trong *Datomic*, **shunning** trong *Fossil*). Việc xóa triệt để rất khó vì bản sao nằm ở SSD, filesystem, và immutable backups.

---

## 2. Xử lý luồng (Processing Streams) & Khác biệt với Batch

Khi đã có stream, có **3 cách xử lý**:
1. Ghi dữ liệu sự kiện ra database, cache, hoặc search index để client khác truy vấn.
2. Đẩy sự kiện tới con người (email alert, push notification, real-time dashboard).
3. Xử lý một hoặc nhiều input stream để tạo ra một hoặc nhiều **derived output streams** thông qua các **operator** hoặc **job** (tiêu thụ input ở chế độ read-only và ghi output kiểu append-only, tương tự Unix pipes và MapReduce ở [[Ch10 - Batch Processing]]).

**Điểm khác biệt sống còn so với Batch Processing:** Vì stream **không bao giờ kết thúc**, các thao tác đòi hỏi đọc toàn bộ đầu vào như **sorting** (và **sort-merge joins**) là **không khả thi**. Cơ chế chịu lỗi cũng khác: không thể khởi động lại từ đầu một stream job đã chạy liên tục suốt nhiều năm mỗi khi bị sập.

---

## 3. Bốn nhóm ứng dụng của Stream Processing

### 3.1. Complex Event Processing (CEP)
Phát triển từ thập niên 1990 để tìm kiếm các **mẫu chuỗi sự kiện (event patterns)** trong luồng (tương tự *regular expression* tìm mẫu ký tự trong chuỗi):
- Dùng ngôn ngữ truy vấn khai báo (như SQL) hoặc giao diện đồ họa mô tả mẫu cần phát hiện; engine duy trì một **máy trạng thái (state machine)** bên trong để khớp mẫu và phát ra một *complex event* khi tìm thấy.
- **Đảo ngược vai trò Database:** Database truyền thống lưu dữ liệu lâu dài và coi truy vấn là tạm thời; CEP **lưu truy vấn dài hạn** và cho luồng dữ liệu liên tục chảy qua các truy vấn đó.
- **Hệ thống tiêu biểu:** *Esper, IBM InfoSphere Streams, Apama, TIBCO StreamBase, SQLstream*; các stream processor phân tán như *Samza* cũng bổ sung *SamzaSQL*.
- **Ứng dụng:** Phát hiện gian lận thẻ tín dụng, giao dịch tài chính tự động, giám sát máy móc nhà máy, hệ thống cảnh báo quân sự/tình báo.

### 3.2. Stream Analytics
Ít quan tâm tới chuỗi sự kiện cụ thể mà tập trung vào **tổng hợp (aggregations) và thống kê** trên số lượng lớn sự kiện theo các khoảng thời gian cố định (**windows**): ví dụ đếm tần suất, tính trung bình trượt (*rolling average*) trong 5 phút qua, tính *99th percentile response time*, hoặc so sánh với cùng kỳ tuần trước để phát hiện bất thường.
- **Thuật toán xác suất (Probabilistic algorithms):** Thường dùng **Bloom filters** (kiểm tra thành viên tập hợp), **HyperLogLog** (ước lượng số phần tử phân biệt — *cardinality*), và thuật toán ước lượng *percentile* để **tiết kiệm RAM**. *Lưu ý:* Việc dùng thuật toán xấp xỉ chỉ là tối ưu hóa bộ nhớ, **bản thân stream processing không hề mặc định phải mất dữ liệu hay thiếu chính xác**.
- **Hệ thống tiêu biểu:** *Apache Storm, Spark Streaming, Apache Flink, Concord, Apache Samza, Kafka Streams*, cùng các dịch vụ cloud như *Google Cloud Dataflow* và *Azure Stream Analytics*.

### 3.3. Maintaining Materialized Views
Cập nhật liên tục các góc nhìn dẫn xuất (caches, search indexes, data warehouses, application state trong event sourcing) khi dữ liệu nguồn thay đổi ([[Ch03 - Storage and Retrieval]]).
- Khác với stream analytics chỉ xét các cửa sổ thời gian ngắn, việc duy trì materialized view đòi hỏi một cửa sổ kéo dài **từ "đầu thời gian" (beginning of time)** đến hiện tại (ngoại trừ các sự kiện cũ bị loại bỏ bởi *log compaction*).
- **Samza** và **Kafka Streams** hỗ trợ tốt mô hình này nhờ dựa trên *Kafka log compaction*.

### 3.4. Search on Streams
Tìm kiếm từng sự kiện đơn lẻ khớp các tiêu chí phức tạp (như *full-text search*): ví dụ dịch vụ theo dõi tin tức báo chí nhắc đến tên công ty/sản phẩm, hoặc người dùng bất động sản đăng ký nhận thông báo khi có nhà mới phù hợp tiêu chí.
- Cũng **đảo ngược** cơ chế search engine truyền thống: **lưu trữ các câu truy vấn (queries)** và cho tài liệu chảy qua chúng (như tính năng **Percolator** của *Elasticsearch*). Để tối ưu khi có hàng triệu truy vấn, người ta đánh index cho cả tập truy vấn lẫn tài liệu.

---

## 4. So sánh với Message Passing và Actor Model

Các hệ thống *Actor frameworks* ([[Ch04 - Encoding and Evolution]]) cũng dùng tin nhắn và sự kiện để giao tiếp giữa các service, nhưng khác với stream processing ở 3 điểm:

| Tiêu chí | Actor Frameworks (Message Passing / RPC) | Stream Processing |
| :--- | :--- | :--- |
| **Mục đích chính** | Quản lý tính đồng thời (*concurrency*) và thực thi phân tán các module. | Kỹ thuật **quản lý dữ liệu (data management)**. |
| **Đặc tính kênh truyền** | Thường tạm thời (**ephemeral**) và **1-1 (one-to-one)**. | Bền bỉ (**durable**) trên event log và **multi-subscriber**. |
| **Cấu trúc luồng** | Giao tiếp tùy ý, có thể tạo **chu trình (cyclic)** request/response. | Thường là **pipeline không chu trình (acyclic DAG)**: mỗi stream là output của một job từ các input stream xác định. |

Vẫn có vùng giao thoa như **Distributed RPC** của *Apache Storm* (phân phối truy vấn người dùng xen kẽ vào luồng sự kiện và tổng hợp kết quả trả về). Tuy nhiên, nhiều actor framework không đảm bảo giao tin nhắn khi crash nên không tự chịu lỗi nếu không tự viết thêm logic retry.
