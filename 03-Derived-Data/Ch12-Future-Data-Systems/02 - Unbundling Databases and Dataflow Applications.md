---
tags:
  - ddia
  - derived-data
  - unbundling
  - dataflow
  - write-path
  - read-path
part: "Part III - Derived Data"
chapter: "Ch12"
status: complete
---

# 02 - Unbundling Databases and Dataflow Applications

Ở mức trừu tượng nhất, **database**, **Hadoop**, và **hệ điều hành (OS)** đều làm cùng một việc: lưu trữ dữ liệu và cho phép xử lý/truy vấn dữ liệu đó. Tuy nhiên, **Unix** và **RDBMS** đi theo hai triết lý trái ngược đã tồn tại từ đầu thập niên 1970:
- **Unix:** Cung cấp trừu tượng phần cứng mức thấp, gọn nhẹ (file là chuỗi byte, pipe kết nối các công cụ nhỏ làm tốt một việc).
- **Relational Databases (RDBMS):** Cung cấp trừu tượng mức cao (SQL, transactions), che giấu sự phức tạp của cấu trúc dữ liệu trên đĩa, concurrency control, crash recovery.

Phong trào NoSQL có thể xem như nỗ lực đưa triết lý mức thấp kiểu Unix vào lưu trữ OLTP phân tán. Phần này khám phá cách **dung hòa cả hai triết lý** bằng cách *tháo rời (unbundling)* các thành phần của cơ sở dữ liệu và kết nối chúng qua **dataflow**.

---

## 1. Composing Data Storage Technologies (Kết hợp các công nghệ lưu trữ dữ liệu)

Các tính năng tích hợp sẵn bên trong một RDBMS thực chất tương đồng sâu sắc với các hệ thống dữ liệu dẫn xuất xây bằng batch/stream processing:
- Secondary indexes $\leftrightarrow$ xây dựng index qua batch/stream.
- Materialized views $\leftrightarrow$ duy trì cache tính toán trước (precomputed cache).
- Replication logs $\leftrightarrow$ Change Data Capture (CDC) đồng bộ sang hệ thống dẫn xuất.
- Full-text search indexes $\leftrightarrow$ đồng bộ sang search engine chuyên biệt.

### Creating an index = Reprocessing + Stream
Khi chạy `CREATE INDEX` trong RDBMS, hệ thống thực hiện 3 bước:
1. Quét một **consistent snapshot** của bảng, trích xuất trường cần đánh chỉ mục, sắp xếp và ghi ra index.
2. Xử lý **backlog** các lệnh ghi phát sinh kể từ lúc chụp snapshot (nếu bảng không bị khóa).
3. Tiếp tục cập nhật index liên tục khi có transaction mới ghi vào bảng.

Quá trình này giống hệt việc dựng một **follower replica mới** ([[Ch05 - Replication]]) hoặc **khởi tạo CDC** với initial snapshot ([[Ch11 - Stream Processing]]).

### The meta-database of everything: Hai hướng kết hợp
Nếu coi toàn bộ luồng dữ liệu trong một tổ chức là một "siêu cơ sở dữ liệu" (meta-database) khổng lồ — nơi batch/stream processor đóng vai trò như triggers, stored procedures và materialized view maintenance — thì có hai hướng để kết hợp các công cụ chuyên biệt:

1. **Federated databases (Cơ sở dữ liệu liên kết / Polystores) — Hợp nhất luồng Đọc (Unifying Reads):**
   - Cung cấp một giao diện truy vấn thống nhất trên nhiều storage engine khác nhau (ví dụ: tính năng **Foreign Data Wrapper** của PostgreSQL).
   - Đi theo truyền thống RDBMS: một hệ thống tích hợp với ngôn ngữ truy vấn bậc cao, ngữ nghĩa đẹp nhưng cài đặt nội bộ phức tạp.
2. **Unbundled databases (Tháo rời cơ sở dữ liệu) — Hợp nhất luồng Ghi (Unifying Writes):**
   - Federated database giải quyết tốt bài toán đọc (read-only), nhưng không giải quyết được bài toán **đồng bộ hóa lệnh ghi** qua nhiều hệ thống lưu trữ khác nhau.
   - Unbundling đi theo truyền thống **Unix**: các công cụ nhỏ làm tốt một việc, giao tiếp qua một giao diện thống nhất mức thấp là **event log / CDC** (tương tự Unix pipes).

### Making unbundling work (Làm cho Unbundling vận hành tin cậy)
Đồng bộ lệnh ghi qua nhiều hệ thống khác nhau bằng giao dịch phân tán (như XA) là hướng đi sai lầm khi vượt ra ngoài ranh giới một công nghệ đơn lẻ. Thay vào đó, **event log có thứ tự kết hợp với consumer lũy đẳng (idempotent consumers)** đơn giản và thực tế hơn nhiều.

Sự kết hợp lỏng (loose coupling) dựa trên event log mang lại lợi ích ở **hai cấp độ**:
1. **Cấp độ hệ thống (System level):** Nếu một consumer chạy chậm hoặc sập, event log sẽ đóng vai trò bộ đệm (buffer) giữ lại thông điệp trên đĩa; producer và các consumer khác vẫn chạy bình thường không bị ảnh hưởng. Khi consumer lỗi hồi phục, nó chỉ việc đọc bù mà không mất dữ liệu — lỗi được cô lập thay vì lan truyền như distributed transactions.
2. **Cấp độ con người (Human/Organization level):** Các nhóm kỹ sư khác nhau có thể phát triển, nâng cấp và bảo trì độc lập từng thành phần thông qua giao diện event log rõ ràng và bền vững.

> [!warning] Unbundled không thay thế hoàn toàn Integrated Systems
> Mục tiêu của unbundling là **độ rộng (breadth)** — kết hợp nhiều công cụ để phục vụ đa dạng workload — chứ không phải cạnh tranh **độ sâu (depth)** trên một workload chuyên biệt (như MPP data warehouse tối ưu cho ad-hoc analytics). Vận hành nhiều hệ thống đồng nghĩa tăng độ phức tạp cấu hình và đường cong học tập. **Nếu một sản phẩm đơn lẻ đáp ứng đủ mọi yêu cầu của bạn, hãy dùng nó** thay vì tự lắp ghép nhiều mảnh rời rạc.

### What's missing? (Mảnh ghép còn thiếu)
Chúng ta vẫn chưa có tương đương của **Unix shell** cho unbundled databases — một ngôn ngữ khai báo bậc cao cho phép viết đơn giản kiểu `mysql | elasticsearch` để tự động đồng bộ toàn bộ dữ liệu ban đầu lẫn luồng thay đổi liên tục mà không cần viết code kết nối thủ công. Các nghiên cứu mới như **differential dataflow** đang hướng tới việc khai báo materialized view cho cả truy vấn đệ quy trên đồ thị (graph) và logic ứng dụng.

---

## 2. Designing Applications Around Dataflow (Thiết kế ứng dụng xoay quanh luồng dữ liệu)

Cách tiếp cận này còn được gọi là **"database inside-out"** (lộn ngược cơ sở dữ liệu), giao thoa với các ngôn ngữ dataflow (*Oz*, *Juttle*), functional reactive programming (*Elm*), logic programming (*Bloom*), và đặc biệt là **bảng tính (spreadsheets)** từ thời *VisiCalc (1979)*: khi một ô input thay đổi, mọi công thức phụ thuộc tự động được tính lại.

### Application code as a derivation function & Separation of Church and State
- Với secondary index chuẩn, database chỉ cần `CREATE INDEX`. Nhưng với **full-text search** (cần tách từ, stemming, từ đồng nghĩa theo ngôn ngữ/miền nghiệp vụ), **machine learning** (feature engineering), hay **UI cache** (phụ thuộc màn hình hiển thị), hàm biến đổi đòi hỏi **custom application code**.
- Cơ sở dữ liệu truyền thống cho phép chạy code qua triggers/stored procedures nhưng rất kém phù hợp cho phát triển phần mềm hiện đại (quản lý package, version control, rolling upgrades, monitoring, gọi dịch vụ mạng). Ngược lại, các nền tảng chạy ứng dụng như **Mesos, YARN, Docker, Kubernetes** sinh ra để làm việc này cực tốt.
- Cộng đồng lập trình hàm có câu nói đùa: *"We believe in the separation of Church and state"* (ám chỉ Alonzo Church — cha đẻ lambda calculus không có trạng thái biến đổi — tách biệt khỏi *mutable state*). Kiến trúc web phổ biến hiện nay giữ **stateless application servers** tách rời khỏi **stateful databases**.
- **Hạn chế của mô hình biến dùng chung thụ động:** Trong phần lớn ngôn ngữ lập trình và database truyền thống, bạn không thể *subscribe* vào sự thay đổi của biến/bảng mà phải **poll** định kỳ.

### Dataflow: Interplay between state changes and application code
Thay vì coi database như biến thụ động để app gọi đọc/ghi đồng bộ, mô hình dataflow coi ứng dụng là chuỗi các **stream operators** phản ứng với dòng sự kiện thay đổi trạng thái (tương tự actor model hay *tuple spaces* thập niên 1980). Lưu ý hai yêu cầu khắt khe hơn so với job queue truyền thống:
1. **Thứ tự ổn định (Stable ordering):** Các view dẫn xuất phải xử lý sự kiện theo cùng thứ tự để nhất quán với nhau (không thể dùng broker giao lại sai thứ tự hay dual writes).
2. **Chịu lỗi (Fault tolerance):** Mất dù chỉ một thông điệp sẽ làm dữ liệu dẫn xuất lệch vĩnh viễn khỏi nguồn gốc (nhiều hệ thống actor mặc định chỉ giữ state trong RAM nên sập máy là mất).

### Stream processors and services (So sánh với Microservices REST/RPC)
- **Ví dụ quy đổi tỷ giá khi mua hàng:**
  - *Cách Microservices (RPC):* Service xử lý đơn hàng gọi synchronous REST/RPC sang exchange-rate service mỗi khi có giao dịch.
  - *Cách Dataflow:* Service xử lý đơn hàng **subscribe sẵn** luồng cập nhật tỷ giá và lưu tỷ giá mới nhất vào local DB (ngay trên cùng máy/process). Khi có đơn hàng, chỉ cần truy vấn local DB — *"The fastest and most reliable network request is no network request at all!"*
- Phép xử lý này thực chất là một **stream-table join** ([[Ch11 - Stream Processing]]). Lưu ý rằng join này có tính **phụ thuộc thời gian (time-dependent)**: nếu sau này tái xử lý lại các sự kiện mua hàng cũ, bạn phải lấy đúng tỷ giá lịch sử tại thời điểm mua gốc chứ không phải tỷ giá hiện tại.

---

## 3. Observing Derived State (Quan sát trạng thái dẫn xuất)

Toàn bộ vòng đời dữ liệu chia làm hai nửa gặp nhau tại tập dữ liệu dẫn xuất:
- **Write path (Đường ghi — Eager evaluation):** Thực hiện *ngay khi dữ liệu mới đi vào* hệ thống (qua các tầng batch/stream processing) để cập nhật sẵn mọi tập dữ liệu dẫn xuất, bất kể đã có ai hỏi xem hay chưa.
- **Read path (Đường đọc — Lazy evaluation):** Chỉ thực hiện *khi có người dùng gửi truy vấn*, đọc từ tập dữ liệu dẫn xuất và ráp thành phản hồi.

Biểu đồ dưới đây minh họa nơi hai đường này giao nhau trong một hệ thống search index:

![[fig-12-01.png]]
*Figure 12-1: Trong một search index, đường ghi (cập nhật tài liệu) gặp đường đọc (truy vấn tìm kiếm).*

**Guided Walkthrough (`fig-12-01.png`):**
- **Nửa trái (`write path`):**
  1. Người dùng gửi yêu cầu `update document` tới `application server`.
  2. `application server` đẩy `new document version` qua bộ `linguistic analysis` (tách từ, chuẩn hóa ngữ nghĩa).
  3. Bộ phân tích xuất ra `terms appearing in document` để cập nhật vào `search index`.
- **Nửa phải (`read path`):**
  1. Người dùng ở phía phải gửi `search query` tới `application server`.
  2. `application server` gửi `expanded search query` tới `search query executor`.
  3. `search query executor` tách thành các `search terms` tra cứu vào `search index` và nhận về `posting lists`.
  4. `search query executor` xử lý logic Boolean và trả `search results` qua `application server` về lại cho người dùng.

### Materialized views and caching: Dịch chuyển ranh giới Write Path / Read Path
- Nếu **không có index**, `write path` không tốn công, nhưng `read path` phải quét toàn bộ tài liệu (như `grep`) — cực chậm.
- Nếu **tính trước kết quả cho mọi truy vấn có thể hỏi**, `read path` chỉ việc lấy ra, nhưng số lượng truy vấn có thể hỏi là vô hạn (hoặc tăng theo hàm mũ số lượng từ khóa) — bất khả thi về thời gian và lưu trữ trên `write path`.
- **Giải pháp thực tế:** Cache / Materialized view cho *các truy vấn phổ biến nhất*, còn truy vấn hiếm vẫn đi qua search index. Như vậy, vai trò của index, cache và materialized view chính là **dịch chuyển ranh giới** làm việc giữa *write path* và *read path* (quay trở lại đúng bài toán fan-out của Twitter cho người thường vs. người nổi tiếng ở [[Ch01 - Reliable, Scalable, Maintainable]]!).

### Stateful, offline-capable clients & End-to-end event streams
- Mô hình web client/server truyền thống mặc định client là *stateless* và chỉ đọc trạng thái tĩnh tại một thời điểm (muốn cập nhật phải reload/poll).
- Với các ứng dụng **offline-first** trên di động và single-page web app có bộ nhớ cục bộ, **pixel trên màn hình chính là materialized view của model object trên thiết bị, còn model object trên thiết bị là một replica cục bộ của dữ liệu trên datacenter**.
- Bằng cách dùng **Server-Sent Events (EventSource API)** hoặc **WebSockets**, server có thể chủ động đẩy dòng thay đổi trạng thái xuống client — tức là **kéo dài `write path` đi thẳng tới tận thiết bị người dùng cuối** (độ trễ end-to-end có thể dưới 1 giây).
- Khi thiết bị mất mạng (offline), cơ chế **consumer offset** của log-based message broker ([[Ch11 - Stream Processing]]) cho phép client kết nối lại và nhận bù toàn bộ sự kiện đã bỏ lỡ. Kết hợp với kiến trúc quản lý state hướng sự kiện trên client (như **Elm**, **React/Flux/Redux**), ta có một **end-to-end event stream** xuyên suốt từ hành động người dùng này tới màn hình người dùng khác.

### Reads are events too (Bản thân lệnh đọc cũng là sự kiện)
Thông thường, write đi qua event log còn read là transient request chọc thẳng vào DB. Tuy nhiên, ta hoàn toàn có thể biểu diễn **lệnh đọc như một luồng sự kiện** và định tuyến cả read lẫn write tới cùng một stream processor:
- **Bản chất là Stream-Table Join:** Một lệnh đọc đơn lẻ (*one-off read*) giống như đi qua toán tử join với bảng trạng thái rồi quên luôn; một lệnh *subscribe* giống như một phép join bền vững với cả sự kiện quá khứ lẫn tương lai.
- **Lợi ích về Data Provenance & Causality:** Ghi lại log các sự kiện đọc giúp tái dựng chính xác *người dùng đã thấy gì trước khi ra quyết định* (ví dụ: ngày giao hàng dự kiến và trạng thái tồn kho mà khách hàng thấy trước khi bấm mua hàng). Dù tốn thêm chi phí I/O và lưu trữ, nếu hệ thống vốn đã log request để vận hành thì việc biến log đó thành nguồn phát request là bước tiến tự nhiên.

### Multi-partition data processing
Với truy vấn chỉ chạm một partition, gửi qua stream là dư thừa. Nhưng với truy vấn phức tạp cần gom dữ liệu từ **nhiều partition khác nhau**, hạ tầng routing, partitioning và joining của stream processor lại rất đắc lực:
- **Storm Distributed RPC:** Dùng tại Twitter để tính tổng số người đã nhìn thấy một URL (hợp tập follower của tất cả những người đã tweet URL đó — vốn nằm rải rác trên nhiều partition).
- **Chống gian lận (Fraud prevention):** Một sự kiện mua hàng cần kiểm tra điểm uy tín (reputation score) của địa chỉ IP, email, địa chỉ thanh toán, địa chỉ giao hàng — mỗi bảng uy tín lại được phân vùng theo khóa khác nhau, tạo thành chuỗi join qua nhiều partition.
- Hệ thống **MPP database** ([[Ch10 - Batch Processing]]) có đồ thị thực thi nội bộ tương tự; nên dùng sẵn MPP database nếu đáp ứng được, và chỉ dùng stream-as-query khi vượt quá giới hạn công cụ có sẵn.
