---
tags:
  - ddia
  - derived-data
  - stream-processing
  - kafka
  - partitioned-logs
part: "Part III - Derived Data"
chapter: "Ch11"
status: complete
aliases:
  - Partitioned Logs
  - Log-Based Message Brokers
  - Consumer Offsets
  - Ring Buffer
related:
  - "[[Ch11 - Stream Processing]]"
  - "[[01 - Transmitting Event Streams and Messaging Systems]]"
  - "[[03 - Databases, Change Data Capture (CDC), and Event Sourcing]]"
  - "[[Ch03 - Storage and Retrieval]]"
  - "[[Ch05 - Replication]]"
  - "[[Ch06 - Partitioning]]"
---

# 02 - Partitioned Logs and Log-Based Message Brokers

> [!important] Core Principle (Nguyên lý cốt lõi)
> Các message broker truyền thống (AMQP/JMS) mang tư duy **truyền tin tạm thời (transient messaging)**: nhận và `ack` tin nhắn là thao tác phá hủy (*destructive*) khiến tin nhắn bị xóa khỏi broker, nên không thể chạy lại (*replay*) hoặc thêm consumer mới đọc dữ liệu quá khứ. **Log-based message brokers** (như Apache Kafka) kết hợp sự bền bỉ của cơ sở dữ liệu với thông báo độ trễ thấp của nhắn tin bằng cách lưu tin nhắn vào các **partitioned append-only logs** trên đĩa.

---

## 1. Hạn chế của AMQP/JMS và ý tưởng Hybrid từ Log

Trong [[Ch10 - Batch Processing]], một ưu điểm lớn của batch job là tính **bất biến của đầu vào (read-only)**: bạn có thể chạy đi chạy lại nhiều lần, thử nghiệm logic xử lý mới mà không làm hỏng dữ liệu gốc.
Ngược lại, ở AMQP/JMS:
- Khi consumer `ack` một tin nhắn, broker xóa nó đi -> không thể chạy lại cùng một consumer để nhận lại kết quả cũ.
- Khi thêm một consumer mới, nó chỉ nhận được các tin nhắn phát sinh *sau* thời điểm đăng ký; mọi tin nhắn trước đó đã mất vĩnh viễn.

Giải pháp lai (*hybrid*) chính là dùng cấu trúc **Log** — một chuỗi bản ghi chỉ nối thêm (**append-only sequence of records**) trên đĩa (đã gặp ở log-structured storage [[Ch03 - Storage and Retrieval]] và replication log [[Ch05 - Replication]]):
- Producer gửi tin nhắn bằng cách **append** vào cuối log.
- Consumer nhận tin nhắn bằng cách **đọc tuần tự** log (giống lệnh `tail -f` trong Unix: khi đọc đến cuối log thì chờ thông báo có bản ghi mới được append).

---

## 2. Kiến trúc Partitioned Logs

Để vượt qua giới hạn thông lượng của một ổ đĩa đơn lẻ, log được **phân vùng (partitioned)** ([[Ch06 - Partitioning]]) trên nhiều máy khác nhau. Mỗi **partition** là một log độc lập, có thể đọc/ghi song song với các partition khác. Một **topic** là tập hợp các partition cùng mang một loại tin nhắn.

![[fig-11-03.png]]
*Figure 11-3: Producer gửi tin nhắn bằng cách nối thêm vào file topic-partition, và consumer đọc tuần tự các file này.*

**Guided Walkthrough (Figure 11-3):**
- **Phía Producer:** `Topic A` có `Partition 0` (đã có offset `1..10`) và `Partition 1` (`1..8`). Hai `Producer client` gửi tin nhắn bằng cách **`append`** vào cuối `Partition 0` của `Topic A` hoặc `Partition 1` của `Topic B` (các ô nét đứt ở cuối dãy).
- **Thứ tự theo Offset:** Trong mỗi partition, broker gán một số thứ tự tăng đơn điệu gọi là **offset** (các số `1, 2, 3...` trong ô). Vì partition là append-only, các tin nhắn trong **cùng một partition có thứ tự toàn phần (totally ordered)**; tuy nhiên **không có cam kết thứ tự giữa các partition khác nhau**.
- **Phía Consumer Group:** `Topic B` gồm `Partition 0` (`1..4`), `Partition 1` (`1..7`), và `Partition 2` (`1..12`). Trong `Consumer group`, có 2 `Consumer client`:
  - Client trên đọc tuần tự (`read sequentially`) cả `Partition 0` (`offset for B.0 = 4`) và `Partition 1` (`offset for B.1 = 5`).
  - Client dưới đọc `Partition 2` (`offset for B.2 = 9`).

Các hệ thống tiêu biểu: **Apache Kafka**, **Amazon Kinesis Streams**, **Twitter DistributedLog** (Google Cloud Pub/Sub có kiến trúc tương tự bên dưới nhưng cung cấp API kiểu JMS). Dù ghi toàn bộ tin nhắn ra đĩa, các hệ thống này vẫn đạt thông lượng **hàng triệu tin nhắn mỗi giây** nhờ phân vùng trên nhiều máy và chịu lỗi nhờ sao chép (*replication*).

---

## 3. So sánh Log-Based Brokers với Traditional Messaging

Log-based broker hỗ trợ **fan-out** một cách tự nhiên vì việc đọc không xóa tin nhắn — nhiều consumer có thể đọc độc lập trên cùng log. Còn để thực hiện **load balancing** trong một consumer group, thay vì giao từng tin nhắn riêng lẻ, broker giao **toàn bộ một hoặc nhiều partition** cho mỗi node consumer, và node đó thường đọc tuần tự bằng một luồng đơn (*single-threaded*).

Cách load balancing thô (*coarse-grained*) này có **2 nhược điểm**:
1. **Giới hạn độ song song:** Số lượng node tối đa cùng chia sẻ công việc tiêu thụ một topic **không thể vượt quá số lượng partition** của topic đó (vì mọi tin nhắn trong cùng 1 partition đều đi về cùng 1 node; việc chia chẵn/lẻ offset hay dùng thread pool cho 1 partition làm phức tạp việc quản lý offset nên thường không được khuyến khích).
2. **Head-of-line blocking:** Nếu một tin nhắn xử lý quá chậm, nó sẽ chặn toàn bộ các tin nhắn phía sau trong cùng partition ([[Ch01 - Reliable, Scalable, Maintainable]]).

> [!important] Khi nào chọn AMQP/JMS vs. Log-Based Broker?
> - **Chọn AMQP/JMS:** Khi mỗi tin nhắn tốn nhiều chi phí xử lý, cần song song hóa linh hoạt ở mức từng tin nhắn (*message-by-message*), và **thứ tự tin nhắn không quá quan trọng**.
> - **Chọn Log-Based (Kafka/Kinesis):** Khi **thông lượng tin nhắn rất cao**, mỗi tin nhắn xử lý nhanh, và **thứ tự tin nhắn là bắt buộc** (hoặc cần khả năng đọc lại lịch sử).

---

## 4. Consumer Offsets

Vì consumer đọc partition theo thứ tự tuần tự, mọi tin nhắn có `offset < current offset` đều đã được xử lý, và `offset > current offset` là chưa đọc:
- Broker **không cần theo dõi `ack` cho từng tin nhắn đơn lẻ** — chỉ cần định kỳ ghi nhận (*checkpoint*) **consumer offset**. Điều này giảm mạnh chi phí quản lý (*bookkeeping overhead*) và cho phép tối ưu bằng *batching* và *pipelining*.
- Nguyên lý này giống hệt **log sequence number (LSN)** trong single-leader database replication ([[Ch05 - Replication]]): *message broker đóng vai trò như leader database, còn consumer giống như follower*.
- **Khi consumer node bị sập:** Một node khác trong consumer group được giao lại các partition của node chết và bắt đầu đọc tiếp từ **offset được ghi nhận gần nhất**. Nếu node cũ đã xử lý một số tin nhắn sau offset đó nhưng chưa kịp lưu offset mới, các tin nhắn này sẽ **bị xử lý lại lần thứ hai** khi khởi động lại (cần cơ chế *idempotence* hoặc *atomic commit* để xử lý).

---

## 5. Quản lý dung lượng đĩa, Consumer chậm và Replay

### Dung lượng đĩa & Ring Buffer
Để không bị cạn đĩa vì append liên tục, log được chia thành nhiều **segment**; các segment cũ sẽ định kỳ bị xóa hoặc chuyển sang lưu trữ lạnh (*archive storage*).
- Cơ chế này hoạt động như một **circular buffer / ring buffer** kích thước hữu hạn trên đĩa.
- **Tính toán thực tế (back-of-the-envelope):** Một ổ cứng lớn điển hình (tại thời điểm viết sách) có dung lượng **6 TB** và tốc độ ghi tuần tự **150 MB/s**. Ngay cả khi ghi hết công suất liên tục, phải mất khoảng **11 giờ** mới đầy ổ đĩa (tỷ lệ này không đổi dù mở rộng ra nhiều ổ đĩa/nhiều máy). Trong thực tế hiếm khi dùng hết băng thông ghi tối đa, nên log thường lưu giữ được **vài ngày đến vài tuần** dữ liệu.
- **Thông lượng ổn định:** Do mọi tin nhắn đều được ghi xuống đĩa ngay từ đầu, thông lượng của log-based broker **hầu như không đổi** bất kể thời gian lưu giữ dữ liệu dài hay ngắn — trái ngược với broker ưu tiên RAM (nhanh khi queue ngắn, nhưng tụt dốc thê thảm khi queue dài phải spill ra đĩa).

### Khi Consumer không theo kịp Producer
Trong 3 chiến lược đối phó consumer chậm (drop, buffer, backpressure), log-based broker là dạng **buffering với bộ đệm lớn kích thước cố định** (giới hạn bởi dung lượng đĩa):
- Nếu consumer tụt hậu quá xa đến mức offset của nó trỏ vào một segment đã bị xóa, nó sẽ bị mất các tin nhắn cũ đó (tức là broker bỏ các tin nhắn quá cũ ngoài phạm vi buffer).
- **Lợi thế vận hành lớn:** Do buffer trên đĩa rất lớn (vài ngày/tuần), hệ thống giám sát (*monitoring*) theo dõi khoảng cách từ consumer tới đầu log (*consumer lag*) và phát cảnh báo để kỹ sư kịp thời sửa lỗi trước khi mất dữ liệu.
- Nếu một consumer bị tụt hậu hoặc sập, **chỉ mình consumer đó bị ảnh hưởng**, hoàn toàn **không làm gián đoạn** các consumer khác hay dịch vụ production (khi consumer tắt hoặc crash, thứ duy nhất còn lại chỉ là con số offset của nó — khác với broker truyền thống nơi queue bỏ quên vẫn tiếp tục tích lũy tin nhắn và chiếm hết RAM của các consumer đang chạy).

### Đọc lại tin nhắn cũ (Replaying Old Messages)
Trong log-based broker, đọc tin nhắn là thao tác **chỉ đọc (read-only)** không làm thay đổi log. Tác dụng phụ duy nhất (ngoài output của consumer) là việc dịch chuyển **consumer offset** — vốn nằm dưới quyền kiểm soát của consumer:
- Bạn có thể khởi chạy một bản sao consumer với offset của ngày hôm qua, ghi output ra một vị trí khác để **xử lý lại (reprocess)** toàn bộ dữ liệu hôm qua với code mới hoặc để sửa lỗi (*bug recovery*).
- Tính chất này đưa log-based messaging tiến gần tới mô hình batch processing ([[Ch10 - Batch Processing]]): tách biệt rõ dữ liệu đầu vào bất biến với dữ liệu dẫn xuất, biến nó thành xương sống lý tưởng để tích hợp luồng dữ liệu (*dataflows*) trong tổ chức.
