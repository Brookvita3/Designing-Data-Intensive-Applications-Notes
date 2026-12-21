---
tags:
  - ddia
  - derived-data
  - stream-processing
  - cdc
  - event-sourcing
part: "Part III - Derived Data"
chapter: "Ch11"
status: complete
aliases:
  - Change Data Capture
  - CDC
  - Event Sourcing
  - Dual Writes
  - Log Compaction
related:
  - "[[Ch11 - Stream Processing]]"
  - "[[02 - Partitioned Logs and Log-Based Message Brokers]]"
  - "[[04 - State, Streams, Immutability, and Stream Processing Uses]]"
  - "[[Ch03 - Storage and Retrieval]]"
  - "[[Ch05 - Replication]]"
  - "[[Ch09 - Consistency and Consensus]]"
---

# 03 - Databases, Change Data Capture (CDC), and Event Sourcing

> [!important] Core Principle (Nguyên lý cốt lõi)
> Mối liên hệ giữa **Databases** và **Streams** sâu sắc hơn nhiều so với việc cùng dùng cấu trúc log trên đĩa: bản thân **replication log** của cơ sở dữ liệu chính là một **luồng sự kiện ghi (stream of database write events)**, và nguyên lý *State Machine Replication* ([[Ch09 - Consistency and Consensus]]) khẳng định mọi replica xử lý cùng một chuỗi event theo cùng thứ tự sẽ đạt cùng trạng thái cuối. Vận dụng tư duy này giúp giải quyết bài toán đồng bộ nhiều hệ thống lưu trữ khác nhau thông qua **Change Data Capture (CDC)** hoặc **Event Sourcing**, thay thế hoàn toàn kỹ thuật *dual writes* đầy rủi ro.

---

## 1. Bài toán đồng bộ nhiều hệ thống (Keeping Systems in Sync) & Lỗi của Dual Writes

Không có một công nghệ đơn lẻ nào đáp ứng được mọi nhu cầu lưu trữ và truy vấn. Một ứng dụng thực tế thường kết hợp: **OLTP database** phục vụ request, **cache** tăng tốc đọc, **full-text index** phục vụ tìm kiếm, và **data warehouse** cho phân tích. Khi dữ liệu thay đổi ở một nơi, tất cả các hệ thống dẫn xuất (*derived data systems*) kia đều phải được cập nhật đồng bộ.

Nếu chạy ETL batch định kỳ quá chậm, nhiều ứng dụng dùng **Dual Writes**: code ứng dụng tự ghi tường minh vào từng hệ thống (ví dụ: ghi DB, rồi cập nhật search index, rồi xóa cache — tuần tự hoặc song song). Tuy nhiên, **dual writes mắc hai lỗi nghiêm trọng**:

1. **Race Condition (Tranh chấp thứ tự ghi):**

![[fig-11-04.png]]
*Figure 11-4: Trong database, X được gán A trước rồi B sau, trong khi tại search index các lệnh ghi đến theo thứ tự ngược lại.*

**Guided Walkthrough (Figure 11-4):**
- `Client 1` muốn đặt `X = A`, còn `Client 2` muốn đặt `X = B`. Cả hai đều gửi lệnh ghi tới `Database` trước rồi mới tới `Search index`.
- Do sự đan xen thời gian (*interleaving*) không may mắn:
  - Tại `Database`: lệnh `set X = A` của `Client 1` đến trước (`ok`), sau đó lệnh `set X = B` của `Client 2` đến sau (`ok`) -> giá trị cuối cùng là **`final value: X = B`**.
  - Tại `Search index`: lệnh `set X = B` của `Client 2` lại đến trước (`ok`), còn lệnh `set X = A` của `Client 1` đến muộn hơn (`ok`) -> giá trị cuối cùng là **`final value: X = A`**.
- **Hệ quả:** Hai hệ thống **mất nhất quán vĩnh viễn** dù không hề có lỗi mạng hay exception nào xảy ra! Nếu không có cơ chế phát hiện ghi đồng thời như *version vectors* ([[Ch05 - Replication]]), một giá trị sẽ âm thầm ghi đè giá trị kia.

2. **Partial Failure (Lỗi một phần):** Một lệnh ghi thành công ở DB nhưng thất bại ở search index. Đảm bảo hoặc cả hai cùng thành công hoặc cả hai cùng thất bại quy về bài toán **atomic commit (2PC)** rất đắt đỏ ([[Ch09 - Consistency and Consensus]]).

> [!warning] Nguyên nhân gốc rễ của Dual Writes
> Trong Figure 11-4, không có một **Leader duy nhất** quyết định thứ tự ghi (cả database và search index đều tự nhận ghi từ nhiều client, tạo ra kịch bản giống *multi-leader replication*). Giải pháp đúng đắn là chọn **một hệ thống làm Leader duy nhất** (ví dụ Database) và biến tất cả các hệ thống còn lại (Search index, Cache, Data warehouse) thành **Follower** của nó.

---

## 2. Change Data Capture (CDC)

Trước đây, replication log của database bị coi là chi tiết nội bộ, không phải API công khai. **Change Data Capture (CDC)** là quá trình quan sát mọi thay đổi dữ liệu được ghi vào một database và trích xuất chúng thành một **luồng sự kiện (stream)** ngay khi vừa ghi, để các hệ thống khác áp dụng theo đúng thứ tự đó.

![[fig-11-05.png]]
*Figure 11-5: Lấy dữ liệu theo đúng thứ tự đã ghi vào một database và áp dụng các thay đổi đó sang các hệ thống khác theo cùng thứ tự.*

**Guided Walkthrough (Figure 11-5):**
- `Client 1` (`set X = A`) và `Client 2` (`set X = B`) chỉ ghi vào duy nhất `System of record database`.
- `Change data capture` trích xuất các thay đổi từ database theo đúng thứ tự ghi và **`append`** vào một `Log of data changes` (`... | X = A | X = B | ...`).
- Các `Derived data systems` (gồm `Search index` và `Data warehouse`) đóng vai trò là `log consumer` đọc tuần tự log này và áp dụng thay đổi (`log consumer applies changes`) theo đúng thứ tự, đảm bảo cuối cùng khớp hoàn toàn với system of record.

### Triển khai CDC
- **Database triggers:** Đăng ký trigger ghi mọi thay đổi các bảng vào một bảng changelog. Tuy nhiên trigger khá mong manh (*fragile*) và gây chi phí hiệu năng (*overhead*) đáng kể.
- **Parsing replication log:** Bền vững hơn nhiều, dù vẫn có thách thức khi xử lý thay đổi schema (*schema changes*). Các công cụ thực tế:
  - Hệ thống quy mô lớn nội bộ: **Databus** (LinkedIn), **Wormhole** (Facebook), **Sherpa** (Yahoo!).
  - Công cụ mã nguồn mở / thương mại: **Bottled Water** (giải mã PostgreSQL WAL), **Maxwell** & **Debezium** (đọc MySQL binlog), **Mongoriver** (đọc MongoDB oplog), **Oracle GoldenGate**.
- **Tính chất bất đồng bộ:** Giống message broker, CDC thường chạy bất đồng bộ (system of record không chờ consumer áp dụng xong mới commit). Ưu điểm là consumer chậm không làm ảnh hưởng system of record; nhược điểm là tồn tại các vấn đề của *replication lag* ([[Ch05 - Replication]]).

### Initial Snapshot & Log Compaction
- **Initial Snapshot:** Vì không thể giữ toàn bộ lịch sử log mãi mãi, khi dựng một hệ thống dẫn xuất mới (như full-text index), ta không thể chỉ đọc các thay đổi gần đây mà phải bắt đầu bằng một **consistent snapshot** gắn với một **position/offset xác định** trong change log, rồi mới áp dụng các thay đổi từ offset đó trở đi.
- **Log Compaction:** Tương tự cơ chế compaction của log-structured storage ([[Ch03 - Storage and Retrieval]]):
  - Engine định kỳ chạy ngầm, tìm các bản ghi có cùng **primary key**, loại bỏ bản ghi cũ và **chỉ giữ lại bản cập nhật mới nhất** cho mỗi key (dùng giá trị null đặc biệt — **tombstone** — để đánh dấu xóa key).
  - Nhờ vậy, dung lượng đĩa chỉ phụ thuộc vào **kích thước dữ liệu hiện tại** của database chứ không phụ thuộc vào tổng số lần ghi trong lịch sử.
  - Khi cần dựng lại search index mới, chỉ cần cho consumer đọc từ **offset 0** của topic đã được log-compacted mà không cần chụp snapshot lại từ database nguồn. **Apache Kafka** hỗ trợ sẵn tính năng log compaction này.

### API hỗ trợ Change Streams
Ngày càng nhiều database hỗ trợ change stream như một giao diện chính thức (*first-class interface*) thay vì phải reverse-engineer replication log:
- **RethinkDB** (cho phép query đăng ký nhận thông báo khi kết quả thay đổi), **Firebase** & **CouchDB** (đồng bộ qua change feed), **Meteor** (dùng MongoDB oplog cập nhật UI).
- **VoltDB:** Cho phép transaction xuất dữ liệu liên tục ra stream dưới dạng một bảng đặc biệt (chỉ cho `insert` tuple, không cho `query`), các consumer bên ngoài đọc tuần tự log các tuple đã commit.
- **Kafka Connect:** Chuẩn hóa việc tích hợp CDC từ nhiều loại database vào Kafka và đẩy ra các hệ thống khác.

---

## 3. Event Sourcing (Tìm nguồn sự kiện)

Xuất phát từ cộng đồng **Domain-Driven Design (DDD)**, **Event Sourcing** cũng lưu mọi thay đổi trạng thái ứng dụng dưới dạng một log các sự kiện bất biến, nhưng ở **tầng trừu tượng khác với CDC**:

| Tiêu chí | Change Data Capture (CDC) | Event Sourcing |
| :--- | :--- | :--- |
| **Tầng áp dụng** | Tầng **database cấp thấp** (trích xuất từ replication log). Ứng dụng vẫn dùng DB kiểu mutable (update/delete tự do) và không cần biết có CDC. | Tầng **logic ứng dụng**: ứng dụng được thiết kế tường minh trên các **immutable events** ghi vào append-only event store (không khuyến khích hoặc cấm update/delete). |
| **Ngữ nghĩa sự kiện** | Mô tả **tác dụng phụ** ở mức bảng/dòng (ví dụ: *"xóa 1 dòng khỏi bảng enrollments, thêm 1 dòng lý do hủy vào bảng feedback"*). | Mô tả **ý định/hành động nghiệp vụ** ở mức ứng dụng (ví dụ: *"sinh viên đã hủy đăng ký khóa học"*). |
| **Tính tiến hóa** | Gắn chặt với cấu trúc bảng hiện tại. | Dễ dàng thêm tính năng mới (ví dụ *"mời người tiếp theo trong danh sách chờ"*) chỉ bằng cách gắn thêm consumer mới vào sự kiện cũ. |

Event sourcing tương đồng với *chronicle data model* và *fact table* trong star schema ([[Ch03 - Storage and Retrieval]]). Có các DB chuyên dụng như **Event Store**, hoặc có thể dùng DB thông thường / log-based broker.

### Tái tạo trạng thái hiện tại (Deriving Current State)
Người dùng cuối muốn xem trạng thái hiện tại (ví dụ giỏ hàng hiện tại), không phải danh sách lịch sử thêm/bớt. Vì vậy ứng dụng dùng một hàm **biến đổi tất định (deterministic)** để dựng **read view** từ event log.
- **Khác biệt về Log Compaction:** Trong CDC, một sự kiện update chứa toàn bộ phiên bản mới của bản ghi theo primary key nên compaction có thể xóa bản ghi cũ. Trong Event Sourcing, sự kiện sau mô tả hành động mới chứ không ghi đè sự kiện trước, nên **không thể log compaction theo cách tương tự** — ta cần giữ toàn bộ lịch sử để tái tạo trạng thái (chỉ lưu **snapshot** của trạng thái hiện tại để tối ưu tốc độ đọc và khôi phục sau sự cố).

### Phân biệt Commands và Events
Triết lý Event Sourcing phân biệt rạch ròi giữa **Command** và **Event**:
1. **Command:** Yêu cầu từ người dùng mới gửi tới — **có thể thất bại** nếu vi phạm ràng buộc toàn vẹn (ví dụ: đăng ký username trùng hoặc đặt ghế máy bay đã có người chọn).
2. **Validation:** Ứng dụng phải kiểm tra hợp lệ **trước** khi biến command thành event (thực hiện đồng bộ bằng serializable transaction ghi nguyên tử cả validate và publish event; hoặc tách thành 2 event: *tentative reservation* -> kiểm tra bất đồng bộ -> *confirmation event*, xem [[Ch09 - Consistency and Consensus]]).
3. **Event:** Một khi được tạo ra, nó trở thành **sự thật bất biến (a fact)** trong log. Ngay cả khi khách hàng hủy vé sau đó, sự thật là họ từng giữ chỗ vẫn đúng, và việc hủy là một event mới nối tiếp vào log. **Consumer không bao giờ được phép từ chối một event** đã nằm trong log.
