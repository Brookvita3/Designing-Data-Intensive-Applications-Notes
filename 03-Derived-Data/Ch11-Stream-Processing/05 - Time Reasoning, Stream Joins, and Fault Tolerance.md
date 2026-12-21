---
tags:
  - ddia
  - derived-data
  - stream-processing
  - event-time
  - stream-joins
  - fault-tolerance
part: "Part III - Derived Data"
chapter: "Ch11"
status: complete
aliases:
  - Event Time vs Processing Time
  - Windowing
  - Stream Joins
  - Exactly-Once Semantics
  - Microbatching and Checkpointing
related:
  - "[[Ch11 - Stream Processing]]"
  - "[[04 - State, Streams, Immutability, and Stream Processing Uses]]"
  - "[[Ch08 - The Trouble with Distributed Systems]]"
  - "[[Ch09 - Consistency and Consensus]]"
  - "[[Ch10 - Batch Processing]]"
---

# 05 - Time Reasoning, Stream Joins, and Fault Tolerance

> [!important] Core Principle (Nguyên lý cốt lõi)
> Xử lý luồng ở quy mô sản xuất đòi hỏi giải quyết ba thách thức kỹ thuật hóc búa nhất: **(1) Lập luận về thời gian** (phân biệt *event time* với *processing time*, xử lý *straggler events* và đồng hồ thiết bị sai lệch), **(2) Kết nối các luồng (Stream Joins)** với 3 biến thể cùng tính phụ thuộc thời gian, và **(3) Chịu lỗi với ngữ nghĩa Exactly-Once** (*effectively-once*) trên một tiến trình chạy vô tận thông qua *microbatching*, *checkpointing*, *atomic commit*, hoặc *idempotence*.

---

## 1. Lập luận về Thời gian (Reasoning About Time)

### Event Time vs. Processing Time
Trong batch processing, để chia dữ liệu theo thời gian, job luôn đọc **timestamp gắn trong sự kiện (event time)** chứ không dùng đồng hồ máy chạy batch (vì có thể xử lý dữ liệu cả năm trong vài phút, và dùng event time giúp kết quả **tất định** khi chạy lại).

Ngược lại, nhiều stream processor dùng **đồng hồ cục bộ của máy xử lý (processing time)** để gom cửa sổ (*windowing*). Cách này đơn giản nhưng **sụp đổ ngay khi có độ trễ xử lý (processing lag)** do hàng đợi tồn đọng, lỗi mạng ([[Ch08 - The Trouble with Distributed Systems]]), tranh chấp tài nguyên, khởi động lại consumer, hay *replaying* dữ liệu quá khứ. Độ trễ mạng cũng gây đảo thứ tự (request ở server A trước server B nhưng event của B tới broker trước A — giống thứ tự phát hành phim *Star Wars*: Tập IV [1977], V [1980], VI [1983] ra trước Tập I [1999], II [2002], III [2005] và VII [2015]).

![[fig-11-07.png]]
*Figure 11-7: Chia cửa sổ theo processing time tạo ra sai lệch giả tạo do sự biến thiên của tốc độ xử lý.*

**Guided Walkthrough (Figure 11-7):**
- **Hai dòng thời gian trên cùng:** `Web server` tạo ra các request với nhịp độ đều đặn. Phía dưới, `Stream processor` gặp sự cố và trải qua giai đoạn **`restarting`** (khối màu xám). Sau khi khởi động lại, các đường nét đứt nối xiên cho thấy `Stream processor` phải xử lý dồn dập lượng *backlog* tồn đọng trước khi trở lại nhịp bình thường.
- **Biểu đồ giữa (`Rate as measured by processing time`):** Tốc độ đo theo processing time ban đầu ở mức `10`, tụt xuống **`0`** trong lúc `restarting`, rồi **vọt tăng bất thường lên gần gấp đôi mức `10`** khi xử lý backlog, sau đó mới giảm dần về `10`.
- **Biểu đồ dưới (`Actual request rate`):** Tốc độ thực tế của các sự kiện là một **đường thẳng đều đặn ở mức `10`** xuyên suốt toàn bộ thời gian. Việc nhầm lẫn *processing time* với *event time* đã tạo ra một "đỉnh lưu lượng ảo" (*anomalous spike*) hoàn toàn sai sự thật!

### Biết khi nào cửa sổ hoàn tất & Xử lý Straggler Events
Khi gom cửa sổ theo **event time** (ví dụ đếm request theo từng phút: phút thứ 37, rồi các event mới đã nhảy sang phút 38, 39), bạn **không bao giờ chắc chắn 100%** rằng đã nhận đủ mọi event của phút 37 chưa — luôn có thể có các **straggler events** (sự kiện đi lạc/đến muộn do bị đệm ở đâu đó vì đứt mạng).

Có **2 cách xử lý** straggler events sau khi đã timeout và đóng cửa sổ:
1. **Bỏ qua (Ignore):** Nếu tỷ lệ straggler nhỏ, bỏ qua chúng, đồng thời theo dõi số event bị bỏ qua như một *metric* và cảnh báo nếu con số này tăng bất thường.
2. **Xuất bản bản sửa đổi (Publish a correction):** Phát hành giá trị cập nhật mới cho cửa sổ đó (có thể kèm thông điệp rút lại/*retract* kết quả cũ).

Một kỹ thuật khác (như trong Google MillWheel) là dùng thông điệp đặc biệt (**watermark** — *"từ giờ trở đi sẽ không có event nào có timestamp nhỏ hơn `t`"*), nhưng khi có nhiều producer trên nhiều máy, consumer phải theo dõi ngưỡng của từng producer và việc thêm/bớt producer trở nên phức tạp.

### Dùng đồng hồ của ai? (Kỹ thuật 3 Timestamps)
Với ứng dụng di động chạy offline rồi gửi bù event sau hàng giờ hoặc hàng ngày, đồng hồ trên thiết bị người dùng (**device clock**) thường bị chỉnh sai ([[Ch08 - The Trouble with Distributed Systems]]), còn đồng hồ máy chủ (**server clock**) lại phản ánh thời điểm nhận tin chứ không phải thời điểm tương tác.
Để hiệu chỉnh, ta ghi **3 timestamps**:
1. Thời điểm sự kiện xảy ra theo **device clock** ($t_{\text{event, device}}$).
2. Thời điểm sự kiện được gửi lên server theo **device clock** ($t_{\text{send, device}}$).
3. Thời điểm server nhận được sự kiện theo **server clock** ($t_{\text{receive, server}}$).

Lấy hiệu $(t_{\text{receive, server}} - t_{\text{send, device}})$ để ước lượng độ lệch đồng hồ giữa thiết bị và server (giả sử độ trễ mạng không đáng kể và độ lệch không đổi giữa lúc xảy ra và lúc gửi), rồi cộng độ lệch này vào $t_{\text{event, device}}$ để suy ra thời điểm thực tế xảy ra sự kiện.

### Bốn loại Windows phổ biến
- **Tumbling window:** Độ dài cố định, **không chồng lấn** — mỗi event thuộc về **duy nhất một** window (ví dụ 1-minute tumbling window: `10:03:00–10:03:59`, `10:04:00–10:04:59`; cài đặt bằng cách làm tròn xuống theo phút).
- **Hopping window:** Độ dài cố định nhưng **cho phép chồng lấn** để làm mượt số liệu (ví dụ window 5 phút với *hop size* 1 phút: `10:03:00–10:07:59`, `10:04:00–10:08:59`; cài đặt bằng cách gộp nhiều tumbling window 1 phút liền kề).
- **Sliding window:** Chứa mọi sự kiện xảy ra **cách nhau trong một khoảng thời gian** $\Delta t$ (ví dụ 5-minute sliding window sẽ gom cả `10:03:39` và `10:08:12` vì cách nhau < 5 phút — điều mà tumbling/hopping mốc cố định không làm được; cài đặt bằng buffer sắp xếp theo thời gian và loại bỏ event hết hạn).
- **Session window:** **Không có độ dài cố định**; gom mọi sự kiện của cùng một người dùng xảy ra gần nhau, và chỉ kết thúc khi người dùng **không hoạt động** trong một khoảng thời gian (ví dụ 30 phút không có event mới — phổ biến trong phân tích hành vi web).

---

## 2. Kết nối các luồng (Stream Joins)

Khác với batch job trên tập dữ liệu tĩnh, stream join phức tạp hơn vì sự kiện mới có thể xuất hiện bất cứ lúc nào. Có **3 loại stream joins**:

### 2.1. Stream-Stream Join (Window Join)
- **Ví dụ:** Tính *click-through rate (CTR)* của kết quả tìm kiếm từ luồng **search events** và luồng **click events** (kết nối qua `session ID`). Không thể chỉ nhúng thông tin search vào click event vì như vậy sẽ bỏ sót các lượt search mà người dùng *không click* kết quả nào.
- **Thách thức:** Khoảng cách giữa search và click rất biến thiên (vài giây, vài ngày, hoặc click đến trước search do trễ mạng).
- **Cách cài đặt:** Chọn một cửa sổ (ví dụ 1 giờ) và lưu **trạng thái** các event trong 1 giờ qua được đánh index theo `session ID`. Khi có search hoặc click mới, thêm vào index tương ứng và kiểm tra index bên kia: nếu khớp thì phát ra event *"đã click"*; nếu search hết hạn mà không thấy click thì phát ra event *"không click"*. (Hai đầu vào có thể là cùng một stream — *self-join*).

### 2.2. Stream-Table Join (Stream Enrichment)
- **Ví dụ:** Làm giàu (*enrich*) luồng *user activity events* (chỉ có `user ID`) bằng thông tin hồ sơ từ database *user profiles*.
- **Cách cài đặt:** Tránh gọi truy vấn mạng tới remote DB cho từng event (quá chậm và dễ làm sập DB). Thay vào đó, nạp một **bản sao cục bộ (local copy)** vào stream processor (dạng in-memory hash table hoặc local disk index, tương tự *map-side hash join* ở [[Ch10 - Batch Processing]]).
- **Cập nhật liên tục:** Khác với batch dùng snapshot tĩnh, stream processor dùng **CDC** đăng ký nhận *changelog stream* của bảng user profiles để cập nhật bản sao cục bộ. Thực chất đây cũng là join giữa 2 stream, trong đó changelog stream dùng một **cửa sổ vô hạn về quá khứ ("beginning of time")** với bản ghi mới ghi đè bản ghi cũ.

### 2.3. Table-Table Join (Materialized View Maintenance)
- **Ví dụ:** Duy trì bộ đệm **Twitter home timeline** (mỗi user có một "hộp thư" riêng). Khi user $u$ đăng tweet mới -> thêm vào timeline mọi follower của $u$; xóa tweet -> xóa khỏi mọi timeline; $u_1$ follow $u_2$ -> thêm tweet gần đây của $u_2$ vào timeline $u_1$; unfollow -> xóa tweet $u_2$ khỏi timeline $u_1$.
- **Bản chất:** Đây chính là duy trì **materialized view** cho câu truy vấn SQL `JOIN` giữa hai bảng `tweets` và `follows` (nhóm theo `follows.follower_id`). Stream processor giữ trạng thái cả hai bảng từ 2 changelog streams. Nếu coi stream là đạo hàm của bảng (Figure 11-6), phép join hai bảng $u \cdot v$ tuân theo quy tắc đạo hàm tích: $(u \cdot v)' = u'v + uv'$ — tức là mọi thay đổi của `tweets` được join với `follows` hiện tại, và mọi thay đổi của `follows` được join với `tweets` hiện tại.

### Tính phụ thuộc thời gian của Joins (Time-Dependence)
Cả 3 loại join đều phải duy trì trạng thái theo thứ tự sự kiện (quan trọng là follow trước rồi unfollow sau, hay ngược lại). Trong partitioned log, thứ tự trong 1 partition được giữ nhưng **không có cam kết thứ tự giữa các stream/partition khác nhau**.
- Nếu thứ tự đan xen giữa 2 stream không xác định (ví dụ user đổi profile đúng lúc có activity event, hoặc bảng **thuế suất** thay đổi theo thời gian khi join với hóa đơn bán hàng), phép join trở nên **không tất định (nondeterministic)** — chạy lại job trên cùng đầu vào có thể cho kết quả khác!
- **Giải pháp (Slowly Changing Dimension — SCD):** Trong data warehouse, mỗi phiên bản của bản ghi (ví dụ mỗi lần đổi thuế suất) được cấp một **ID định danh riêng**, và hóa đơn bán hàng lưu ID của phiên bản thuế suất tại thời điểm bán. Cách này làm phép join **tất định**, nhưng đánh đổi là **không thể dùng log compaction** vì phải giữ lại mọi phiên bản lịch sử.

---

## 3. Chịu lỗi trong Stream Processing (Fault Tolerance)

Trong batch processing, task lỗi được chạy lại và output dở dang bị hủy bỏ, tạo cảm giác mọi bản ghi được xử lý **exactly-once** (chính xác hơn là **effectively-once**). Với stream vô tận, ta không thể chờ job kết thúc mới công bố output.

### Microbatching và Checkpointing
- **Microbatching (Spark Streaming):** Cắt stream thành các lô nhỏ (thường khoảng **1 giây** — đánh đổi giữa overhead điều phối nếu quá nhỏ và độ trễ hiển thị kết quả nếu quá lớn) và xử lý như batch mini. Cách này ngầm tạo ra *tumbling window* theo *processing time*; các window lớn hơn phải tự truyền trạng thái qua các microbatch.
- **Checkpointing (Apache Flink):** Định kỳ chèn các *barriers* vào luồng tin nhắn để chụp **rolling checkpoints** của trạng thái xuống lưu trữ bền vững mà không ép buộc kích thước window. Nếu operator crash, nó khôi phục từ checkpoint gần nhất và hủy output sinh ra sau checkpoint đó.

> [!warning] Giới hạn với tác dụng phụ bên ngoài (External Side Effects)
> Microbatching và checkpointing đảm bảo ngữ nghĩa *exactly-once* **bên trong** framework. Nhưng ngay khi output thoát ra ngoài (ghi vào database ngoài, gửi tin nhắn tới broker khác, gửi email), framework không thể thu hồi được nữa — khởi động lại task lỗi sẽ khiến tác dụng phụ bên ngoài xảy ra **hai lần**.

### Atomic Commit & Idempotence
Để đạt *effectively-once* cả với tác dụng phụ:
1. **Atomic Commit (tái khám phá):** Gộp toàn bộ thay đổi trạng thái, tin nhắn gửi đi, ghi DB và dịch chuyển consumer offset thành một giao dịch nguyên tử. Khác với XA truyền thống ([[Ch09 - Consistency and Consensus]]), **Google Cloud Dataflow**, **VoltDB** (và kế hoạch trên **Apache Kafka**) giữ giao dịch **nội bộ trong framework** và gộp nhiều input message vào một transaction để giảm chi phí (*amortize overhead*).
2. **Idempotence (Tính lũy đẳng):** Thao tác thực hiện nhiều lần cho kết quả y hệt thực hiện một lần (ví dụ `set key = value` là idempotent; `increment counter` thì **không**). Có thể biến thao tác không idempotent thành idempotent bằng cách gắn thêm metadata — ví dụ lưu kèm **Kafka offset** của tin nhắn gây ra lần ghi cuối cùng vào DB ngoài (như **Storm Trident**) để bỏ qua nếu offset đó đã được xử lý.
   - *Điều kiện của Idempotence:* Phải replay đúng thứ tự (log-based broker đáp ứng được), xử lý phải **tất định**, không có node nào khác ghi đè đồng thời vào cùng giá trị, và phải dùng **fencing** ([[Ch08 - The Trouble with Distributed Systems]]) khi failover để ngăn node cũ (tưởng chết nhưng còn sống) gây nhiễu.

### Tái tạo trạng thái sau sự cố (Rebuilding State After a Failure)
Mọi stream processor có trạng thái (*stateful* — dùng cho windowed aggregation hoặc join) đều phải khôi phục được trạng thái khi crash:
- **Lưu trạng thái cục bộ và sao chép định kỳ:** Tránh truy vấn remote DB vì độ trễ cao. **Flink** chụp snapshot trạng thái định kỳ ra HDFS; **Samza** và **Kafka Streams** ghi thay đổi trạng thái vào một **Kafka topic có bật log compaction** (giống CDC); **VoltDB** xử lý dư thừa mỗi tin nhắn trên nhiều node.
- **Tái tạo trực tiếp từ Input Streams:** Nếu cửa sổ ngắn, chỉ cần replay lại các event trong cửa sổ đó; nếu là bản sao DB cục bộ từ CDC, chỉ cần đọc lại từ log-compacted change stream. Đánh đổi giữa trạng thái cục bộ và từ xa phụ thuộc vào độ trễ/băng thông mạng so với đĩa của hạ tầng thực tế.
