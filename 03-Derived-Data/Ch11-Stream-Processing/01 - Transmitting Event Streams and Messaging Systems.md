---
tags:
  - ddia
  - derived-data
  - stream-processing
  - messaging
  - message-brokers
part: "Part III - Derived Data"
chapter: "Ch11"
status: complete
aliases:
  - Event Streams
  - Messaging Systems
  - Message Brokers
  - Load Balancing vs Fan-Out
related:
  - "[[Ch11 - Stream Processing]]"
  - "[[Ch10 - Batch Processing]]"
  - "[[02 - Partitioned Logs and Log-Based Message Brokers]]"
  - "[[Ch04 - Encoding and Evolution]]"
  - "[[Ch08 - The Trouble with Distributed Systems]]"
---

# 01 - Transmitting Event Streams and Messaging Systems

> [!important] Core Principle (Nguyên lý cốt lõi)
> **Stream processing** (xử lý luồng) là phiên bản xử lý tăng dần trên **dữ liệu không giới hạn (unbounded data)** của [[Ch10 - Batch Processing]]. Thay vì chờ gom đủ một tập tin tĩnh theo ngày/giờ rồi mới chạy batch, hệ thống xử lý từng **event** ngay khi nó phát sinh. Để truyền tải các event từ nơi tạo ra (*producer*) đến nơi tiêu thụ (*consumer*) với độ trễ thấp, ta không thể dựa vào việc *polling* cơ sở dữ liệu truyền thống mà phải dùng các hệ thống nhắn tin (*messaging systems*) hoặc *message brokers*.

---

## 1. Từ Batch có giới hạn đến Stream vô tận

Trong [[Ch10 - Batch Processing]], mọi thuật toán (như thao tác *sort* cốt lõi của MapReduce) đều dựa trên một giả định lớn: **dữ liệu đầu vào là hữu hạn (bounded)** — có kích thước xác định để job biết khi nào đã đọc xong toàn bộ đầu vào trước khi xuất kết quả.

Tuy nhiên, trong thực tế, phần lớn dữ liệu là **unbounded** (không có điểm kết thúc): người dùng tạo ra dữ liệu hôm qua, hôm nay, và sẽ tiếp tục tạo ra vào ngày mai. Để chạy batch trên dữ liệu vô tận, ta buộc phải **chia cắt nhân tạo (artificially divide)** dữ liệu thành các lát cắt thời gian cố định (ví dụ: xử lý dữ liệu cả ngày vào cuối mỗi ngày, hoặc mỗi giờ).
- **Nhược điểm của lát cắt dài (theo ngày):** Thay đổi ở đầu vào phải mất một ngày sau mới phản ánh ở đầu ra — quá chậm đối với người dùng hiện đại.
- **Giải pháp:** Giảm kích thước lát cắt xuống từng giây, hoặc **loại bỏ hoàn toàn các lát cắt cố định** và xử lý liên tục từng sự kiện ngay khi nó xảy ra — đó chính là **Stream Processing**.

> [!important] Khái niệm Stream & Event
> - **Stream** là dữ liệu được cung cấp tăng dần theo thời gian (tương tự `stdin`/`stdout` trong Unix, lazy lists, `FileInputStream` trong Java, kết nối TCP, hay luồng audio/video).
> - **Event** (tương đương một *record* trong file batch) là một đối tượng nhỏ, **tự chứa (self-contained)**, **bất biến (immutable)**, mô tả chi tiết một sự việc đã xảy ra tại một thời điểm cụ thể.
> - Một event thường chứa **timestamp** theo đồng hồ thời gian thực (*time-of-day clock*, xem [[Ch08 - The Trouble with Distributed Systems]]) và được mã hóa (*encoded*) dạng chuỗi văn bản, JSON, hoặc định dạng nhị phân ([[Ch04 - Encoding and Evolution]]).
> - Event được tạo ra một lần bởi **producer** (còn gọi là *publisher* hoặc *sender*), gom theo **topic** (hoặc *stream*), và có thể được xử lý bởi nhiều **consumer** (*subscriber* hoặc *recipient*).

### Tại sao không dùng Database + Polling?
Về nguyên tắc, producer có thể ghi mọi event vào một file hoặc database, còn consumer định kỳ **poll** (hỏi thăm) để lấy các event mới từ lần chạy trước. Tuy nhiên:
- Khi giảm độ trễ xuống mức xử lý liên tục, tần suất poll tăng vọt trong khi tỷ lệ truy vấn trả về dữ liệu mới giảm mạnh -> **lãng phí tài nguyên và chi phí overhead cực lớn**.
- **Database triggers** (kích hoạt khi có dòng mới chèn vào bảng) tuy tồn tại trong RDBMS nhưng năng lực rất hạn chế và thường chỉ là tính năng phụ trợ, không được thiết kế cho luồng sự kiện quy mô lớn.
- Do đó, các công cụ chuyên biệt đã ra đời để **thông báo (notify)** cho consumer ngay khi có event mới.

---

## 2. Hệ thống nhắn tin (Messaging Systems) & 2 Câu hỏi phân loại

Trong mô hình **publish/subscribe**, nhiều producer gửi tin nhắn vào cùng một topic và nhiều consumer nhận tin nhắn từ topic đó (mở rộng hơn hẳn kênh 1-1 như Unix pipe hay TCP). Để phân biệt các hệ thống nhắn tin, Martin Kleppmann đặt ra **hai câu hỏi thiết kế cốt lõi**:

1. **Điều gì xảy ra nếu producer gửi nhanh hơn tốc độ consumer xử lý?** Có 3 lựa chọn:
   - **Drop messages** (bỏ qua/đánh rơi tin nhắn).
   - **Buffer messages in a queue** (đệm tin nhắn vào hàng đợi): cần xét xem hàng đợi có bị tràn RAM và làm sập hệ thống không, hay sẽ ghi xuống đĩa (*spill to disk*) và việc đọc/ghi đĩa đó ảnh hưởng ra sao đến hiệu năng.
   - **Backpressure / Flow control** (áp dụng áp suất ngược — chặn producer không cho gửi thêm): ví dụ Unix pipe và TCP dùng buffer kích thước cố định; khi đầy, bên gửi bị block cho đến khi bên nhận đọc bớt dữ liệu ra.
2. **Điều gì xảy ra nếu node bị sập (crash) hoặc mất mạng tạm thời — tin nhắn có bị mất không?**
   - Đảm bảo **durability** đòi hỏi ghi xuống đĩa và/hoặc **replication** ([[Ch05 - Replication]]), đi kèm chi phí về hiệu năng.
   - Nếu ứng dụng chấp nhận mất mát (ví dụ dữ liệu cảm biến định kỳ gửi lại giá trị mới sau vài giây), ta có thể đổi lấy **throughput cao hơn và latency thấp hơn** trên cùng phần cứng. Nhưng nếu mất quá nhiều gói tin, các chỉ số (*metrics*) có thể bị sai lệch âm thầm. Ngược lại, nếu đang **đếm số sự kiện** (*counting events*), mọi tin nhắn bị mất đều làm bộ đếm bị sai.

---

## 3. Direct Messaging từ Producer đến Consumer

Một số hệ thống giao tiếp trực tiếp qua mạng mà không cần node trung gian (*brokerless*):
- **UDP multicast:** Phổ biến trong ngành tài chính (ví dụ dữ liệu sàn chứng khoán) nhờ độ trễ cực thấp. Dù UDP không đáng tin cậy, giao thức tầng ứng dụng có thể tự khôi phục gói tin mất (producer phải lưu lại các gói đã gửi để truyền lại theo yêu cầu).
- **Brokerless messaging libraries:** Như **ZeroMQ** và **nanomsg**, cài đặt mô hình pub/sub trực tiếp trên TCP hoặc IP multicast.
- **StatsD và Brubeck:** Dùng UDP không tin cậy để thu thập metrics từ các máy trong mạng (trong giao thức StatsD, *counter metrics* chỉ chính xác nếu nhận đủ mọi gói tin; dùng UDP khiến số liệu chỉ mang tính xấp xỉ).
- **Webhooks (HTTP / RPC trực tiếp):** Consumer mở một service trên mạng và đăng ký *callback URL* với producer; mỗi khi có event, producer gọi thẳng HTTP/RPC tới URL đó.

> [!warning] Giới hạn của Direct Messaging
> Các hệ thống truyền tin trực tiếp thường **giả định producer và consumer luôn online**. Nếu consumer offline, nó sẽ bỏ lỡ các tin nhắn gửi trong lúc mất kết nối. Dù một số giao thức cho phép producer thử gửi lại (*retry*), cơ chế này vẫn thất bại nếu **producer bị crash** và làm mất bộ đệm các tin nhắn đang chờ gửi lại.

---

## 4. Message Brokers (Hàng đợi tin nhắn trung gian)

Giải pháp phổ biến hơn là gửi tin nhắn thông qua một **message broker** (hay *message queue*) — thực chất là một dạng cơ sở dữ liệu được tối ưu hóa cho việc xử lý luồng tin nhắn, chạy như một server trung gian:
- **Chịu lỗi kết nối tốt hơn:** Broker tập trung dữ liệu nên dễ dàng xử lý khi client kết nối, ngắt kết nối, hoặc sập. Trách nhiệm về **durability** được chuyển về broker (giữ trong RAM hoặc ghi ra đĩa tùy cấu hình).
- **Xử lý consumer chậm:** Thường cho phép **unbounded queueing** (xếp hàng không giới hạn, tùy cấu hình) thay vì drop hay backpressure.
- **Bất đồng bộ (Asynchronous):** Khi gửi tin, producer thường chỉ chờ broker xác nhận đã nhận vào buffer chứ **không chờ consumer xử lý xong**. Tin nhắn sẽ được giao cho consumer tại một thời điểm không xác định trong tương lai (thường tính bằng phần nhỏ của giây, nhưng có thể rất lâu nếu hàng đợi tồn đọng).

### So sánh Message Brokers với Databases
Một số message broker thậm chí có thể tham gia giao thức **Two-Phase Commit (2PC)** qua XA/JTA ([[Ch07 - Transactions]], [[Ch09 - Consistency and Consensus]]). Tuy nhiên, giữa message broker truyền thống (theo chuẩn **JMS**, **AMQP** như *RabbitMQ, ActiveMQ, HornetQ, Qpid, TIBCO Enterprise Message Service, IBM MQ, Azure Service Bus, Google Cloud Pub/Sub*) và database vẫn có 4 khác biệt thực tế lớn:

| Tiêu chí | Databases | Traditional Message Brokers (AMQP/JMS) |
| :--- | :--- | :--- |
| **Lưu trữ dữ liệu** | Giữ dữ liệu cho đến khi bị xóa tường minh. | Tự động **xóa tin nhắn** ngay sau khi giao thành công cho consumer (không phù hợp lưu trữ dài hạn). |
| **Kích thước tập làm việc** | Thiết kế cho dữ liệu lớn trên đĩa. | Giả định **working set nhỏ** (hàng đợi ngắn). Nếu consumer chậm làm queue phình to và phải đẩy xuống đĩa (*spill to disk*), thông lượng toàn hệ thống suy giảm mạnh. |
| **Cách chọn dữ liệu** | Hỗ trợ secondary indexes và truy vấn linh hoạt. | Hỗ trợ đăng ký (*subscribe*) theo tập con các topic khớp mẫu (*pattern*). |
| **Phản ứng với thay đổi** | Trả về kết quả tại một **point-in-time snapshot**; client không tự biết dữ liệu đã cũ trừ khi poll lại. | Không hỗ trợ truy vấn tùy ý, nhưng **chủ động thông báo** cho client ngay khi có dữ liệu/tin nhắn mới. |

---

## 5. Hai mẫu phân phối tin nhắn: Load Balancing vs. Fan-Out

Khi có nhiều consumer cùng đọc một topic, có hai mẫu kiến trúc chính:

![[fig-11-01.png]]
*Figure 11-1: (a) Load balancing: chia sẻ công việc tiêu thụ một topic giữa các consumer; (b) Fan-out: giao mỗi tin nhắn tới tất cả các consumer.*

**Guided Walkthrough (Figure 11-1):**
- **Phần (a) — Load balancing:** `Producer 1` và `Producer 2` gửi lần lượt các tin nhắn `m1`, `m2`, `m3`, `m4`, `m5` vào `Broker`. Broker phân phối mỗi tin nhắn cho **duy nhất một** consumer: `Consumer 2` nhận `m1` và `m3`, trong khi `Consumer 1` nhận `m2` và `m4`. Mẫu này giúp song song hóa khi chi phí xử lý mỗi tin nhắn cao (trong AMQP là nhiều client đọc chung 1 queue; trong JMS gọi là *shared subscription*).
- **Phần (b) — Fan-out:** Cũng với chuỗi tin nhắn `m1`..`m5` tại `Broker`, mỗi tin nhắn được nhân bản và gửi tới **tất cả** các consumer: cả `Consumer 1` và `Consumer 2` đều nhận đủ `m1`, `m2`, `m3`, `m4` độc lập với nhau — tương đương việc nhiều batch job khác nhau cùng đọc chung một file đầu vào (trong JMS là *topic subscriptions*; trong AMQP là *exchange bindings*).
- **Kết hợp cả hai:** Có thể thiết lập nhiều nhóm consumer (*consumer groups*) cùng *fan-out* nhận toàn bộ tin nhắn từ một topic, nhưng bên trong mỗi nhóm lại dùng *load balancing* để chỉ một node xử lý mỗi tin nhắn.

---

## 6. Acknowledgments và Redelivery (Xác nhận & Giao lại)

Vì consumer có thể sập bất cứ lúc nào (sau khi nhận tin nhắn nhưng chưa xử lý xong), broker sử dụng cơ chế **acknowledgments (ack)**:
- Client phải gửi `ack` tường minh khi đã xử lý xong để broker xóa tin nhắn khỏi hàng đợi.
- Nếu kết nối đóng hoặc timeout mà broker chưa nhận được `ack`, broker coi như tin nhắn chưa được xử lý và **giao lại (redeliver)** cho một consumer khác.
- *Lưu ý:* Có thể tin nhắn đã được xử lý xong nhưng gói `ack` bị mất trên mạng — để xử lý triệt để trường hợp này cần giao thức atomic commit ([[Ch09 - Consistency and Consensus]]).

### Hệ quả đảo lộn thứ tự (Message Reordering)

![[fig-11-02.png]]
*Figure 11-2: Consumer 2 bị sập khi đang xử lý m3, nên m3 được giao lại cho Consumer 1 ở thời điểm muộn hơn.*

**Guided Walkthrough (Figure 11-2):**
1. Ban đầu, tin nhắn được xử lý gần như đúng thứ tự gửi: `Consumer 2` xử lý `m1` và gửi `ack`; `Consumer 1` nhận `m2` và xử lý bình thường.
2. Khi `Consumer 2` đang xử lý `m3`, nó bị **sập (`crashed`)** trước khi kịp gửi `ack`. Trong lúc đó, `Broker` đã giao `m4` cho `Consumer 1` (và `Consumer 1` gửi `ack` cho `m2`, rồi xử lý `m4`).
3. Broker phát hiện `Consumer 2` không ack `m3` nên **giao lại `m3` cho `Consumer 1`** sau `m4`, rồi mới giao tiếp `m5`.
4. Kết quả: `Consumer 1` xử lý theo thứ tự **`m4`, `m3`, `m5`** — đảo ngược so với thứ tự `m3` rồi `m4` mà `Producer 1` đã gửi!

> [!warning] Tính tất yếu của Reordering khi Load Balancing + Redelivery
> Ngay cả khi message broker cố gắng giữ thứ tự tin nhắn (như chuẩn JMS và AMQP yêu cầu), sự kết hợp giữa **load balancing** và **redelivery** chắc chắn sẽ gây ra **reordering** khi có sự cố. Cách duy nhất để tránh là dùng hàng đợi riêng cho từng consumer (không dùng load balancing). Reordering không đáng ngại nếu các tin nhắn hoàn toàn độc lập, nhưng sẽ gây lỗi nghiêm trọng nếu giữa chúng có **quan hệ phụ thuộc nhân quả (causal dependencies)**.
