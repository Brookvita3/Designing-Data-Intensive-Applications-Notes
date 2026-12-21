---
tags:
  - ddia
  - derived-data
  - correctness
  - end-to-end
  - integrity
  - auditing
part: "Part III - Derived Data"
chapter: "Ch12"
status: complete
---

# 03 - Aiming for Correctness (End-to-End, Constraints, Integrity, Auditing)

Với các dịch vụ *stateless* chỉ đọc dữ liệu, nếu có lỗi chỉ cần sửa bug và khởi động lại. Ngược lại, các hệ thống *stateful* như cơ sở dữ liệu được thiết kế để nhớ dữ liệu vĩnh viễn — nếu hỏng hóc xảy ra, hậu quả cũng kéo dài vĩnh viễn. Trong khoảng bốn thập kỷ qua, **ACID transactions** ([[Ch07 - Transactions]]) là công cụ chuẩn mực để đảm bảo tính đúng đắn, nhưng nền tảng này thực tế mong manh hơn vẻ ngoài: các mức cô lập yếu (weak isolation levels) gây nhiều nhầm lẫn, và các thử nghiệm **Jepsen** của Kyle Kingsbury đã phơi bày nhiều sai lệch giữa cam kết an toàn của các sản phẩm với hành vi thực tế khi gặp sự cố mạng hoặc crash.

---

## 1. The End-to-End Argument for Databases (Lập luận đầu-cuối cho cơ sở dữ liệu)

Ngay cả khi dùng hệ thống có **serializable transactions**, ứng dụng vẫn **không** mặc nhiên miễn nhiễm với mất mát hay sai lệch dữ liệu (ví dụ: bug ứng dụng ghi nhầm hoặc xóa nhầm dữ liệu — dữ liệu bất biến append-only giúp khôi phục dễ hơn nhưng vẫn chưa đủ).

### Exactly-once execution & Duplicate suppression
Nếu xử lý một thông điệp gặp sự cố, bạn chỉ có thể chọn bỏ cuộc (mất dữ liệu) hoặc thử lại (retry). Nhưng thử lại mang rủi ro: thao tác thực chất đã thành công ở lần đầu, chỉ là phản hồi bị mất — dẫn đến xử lý hai lần (ví dụ: trừ tiền khách hàng hai lần).

- **Giới hạn của TCP và Transaction theo kết nối:** TCP dùng sequence number để khử trùng lặp gói tin, nhưng chỉ có hiệu lực *trong phạm vi một kết nối TCP duy nhất*. Xét **Example 12-1** (chuyển $11 từ tài khoản `4321` sang `1234`):
  ```sql
  BEGIN TRANSACTION;
  UPDATE accounts SET balance = balance + 11.00 WHERE account_id = 1234;
  UPDATE accounts SET balance = balance - 11.00 WHERE account_id = 4321;
  COMMIT;
  ```
  Nếu mạng đứt sau khi gửi `COMMIT` nhưng trước khi nhận phản hồi, client không biết transaction đã commit hay abort ([[Ch08 - The Trouble with Distributed Systems]]). Khi kết nối lại và retry, thao tác nằm ngoài phạm vi khử trùng lặp của TCP; vì lệnh `UPDATE` không lũy đẳng, tài khoản có thể bị chuyển **$22** thay vì **$11**.
- **Giới hạn ở tầng trình duyệt / mạng di động:** Ngay cả khi dùng Two-Phase Commit (2PC) tách transaction khỏi kết nối TCP, người dùng dùng mạng 3G/4G yếu bấm HTTP `POST` gửi đi thành công nhưng rớt mạng trước khi nhận response, rồi bấm gửi lại (*"Are you sure you want to submit this form again?"*). Từ góc nhìn web server và database, đó là một request và một transaction hoàn toàn mới (mô hình *Post/Redirect/Get* cũng không cứu được nếu chính request `POST` bị timeout).

### Operation identifiers (Mã định danh thao tác đầu-cuối)
Để đảm bảo tính lũy đẳng (idempotence) xuyên suốt nhiều chặng mạng, client phải tạo một **unique operation ID** (ví dụ: UUID trong hidden form field hoặc hash của các trường form) và truyền thẳng xuống tận database (**Example 12-2**):

```sql
ALTER TABLE requests ADD UNIQUE (request_id);

BEGIN TRANSACTION;
INSERT INTO requests
  (request_id, from_account, to_account, amount)
  VALUES('0286FDB8-D7E1-423F-B40B-792B3608036C', 4321, 1234, 11.00);
UPDATE accounts SET balance = balance + 11.00 WHERE account_id = 1234;
UPDATE accounts SET balance = balance - 11.00 WHERE account_id = 4321;
COMMIT;
```
- Nhờ ràng buộc `UNIQUE (request_id)` (mà phần lớn RDBMS thực thi đúng ngay cả ở mức cô lập yếu), lần thử lại thứ hai sẽ bị từ chối khi `INSERT` và transaction bị abort.
- Hơn nữa, bảng `requests` ở đây đóng vai trò như một **event log**: việc cập nhật số dư thậm chí có thể tách ra cho downstream consumer xử lý bất đồng bộ từ event đó (miễn là deduplicate theo `request_id`).

### The End-to-End Argument (Saltzer, Reed, and Clark, 1984)
> [!important] Phát biểu của Lập luận đầu-cuối (End-to-End Argument)
> Một chức năng chỉ có thể được cài đặt **đầy đủ và chính xác** với tri thức và sự tham gia của ứng dụng đứng tại **hai đầu mút (endpoints)** của hệ thống truyền thông. Việc cung cấp chức năng đó như một tính năng ở tầng giữa của hệ thống truyền thông là không thể đủ (dù phiên bản chưa hoàn chỉnh ở tầng thấp vẫn có ích để tối ưu hiệu năng).

Lập luận này đúng đồng thời cho cả 3 bài toán:
1. **Khử trùng lặp (Duplicate suppression):** TCP deduplication hay stream processor exactly-once không thể ngăn người dùng gửi lại HTTP POST khi timeout; phải có `request_id` từ client xuống DB.
2. **Kiểm tra toàn vẹn (Checksums):** Checksum của Ethernet, TCP, TLS phát hiện lỗi gói tin trên dây mạng, nhưng không phát hiện lỗi do bug phần mềm ở hai đầu hay lỗi trên đĩa cứng $\rightarrow$ cần **end-to-end checksums**.
3. **Mã hóa (Encryption):** Mật khẩu WiFi bảo vệ chặng không dây, TLS bảo vệ đường truyền tới server nhưng không bảo vệ nếu server bị xâm nhập $\rightarrow$ cần **end-to-end encryption & authentication**.

Các cơ chế tầng thấp vẫn rất giá trị vì chúng giảm mạnh xác suất lỗi ở tầng cao, nhưng tự thân chúng **không bao giờ đủ** để đảm bảo tính đúng đắn đầu-cuối.

---

## 2. Enforcing Constraints (Thực thi các ràng buộc)

Các ràng buộc như **tính duy nhất (uniqueness constraints)** — username/email duy nhất, không có hai file trùng tên, không đặt trùng ghế máy bay/rạp hát — hay đảm bảo số dư không âm, không bán vượt tồn kho, không đặt trùng phòng họp đều có cùng bản chất.

### Uniqueness constraints require consensus
Trong hệ thống phân tán, để từ chối ngay lập tức một ghi chép vi phạm tính duy nhất khi có nhiều yêu cầu đồng thời, **điều phối đồng bộ (consensus)** là không thể tránh khỏi:
- Cách phổ biến nhất là dồn qua một **single leader**, hoặc mở rộng theo chiều ngang bằng cách **partition theo hash của giá trị cần duy nhất** (ví dụ: partition theo `request_id` hoặc `username`).
- **Asynchronous multi-leader replication bị loại trừ**, vì hai leader có thể đồng thời chấp nhận hai giá trị trùng nhau.

### Uniqueness in log-based messaging
Trong kiến trúc unbundled dựa trên log, stream processor đọc tuần tự từng partition trên một luồng đơn (single thread). Do đó, nếu log được **partition theo giá trị cần duy nhất**, stream processor có thể quyết định tất định thao tác nào đến trước:
1. Mọi yêu cầu đăng ký `username` được đóng gói thành message và ghi vào partition theo `hash(username)`.
2. Một stream processor đọc tuần tự partition đó và dùng local DB theo dõi các `username` đã chiếm: nếu chưa có thì lưu lại và phát message *success* ra output stream; nếu đã có thì phát message *rejection*.
3. Client lắng nghe output stream để nhận kết quả *success* hoặc *rejection*.

Thuật toán này tương đương với việc cài đặt linearizable storage bằng [[Ch09 - Consistency and Consensus|Total Order Broadcast]], mở rộng thông lượng dễ dàng bằng cách tăng số partition, và xử lý được mọi định nghĩa xung đột tùy ý của ứng dụng (tương tự hướng tiếp cận của **Bayou** thập niên 1990).

### Multi-partition request processing (Xử lý yêu cầu đa phân vùng không cần Atomic Commit)
Trong **Example 12-2**, `request_id`, tài khoản người trả `A` và tài khoản người nhận `B` có thể nằm ở **3 partition độc lập khác nhau**. Thay vì dùng atomic commit khóa cả 3 partition (gây nghẽn thông lượng), ta chia làm 2 giai đoạn với khóa phân vùng khác nhau:
1. Client gắn `request_id` duy nhất và ghi yêu cầu chuyển tiền thành **một message đơn lẻ** vào partition theo `request_id` (ghi một đối tượng là thao tác nguyên tử trong hầu hết hệ thống dữ liệu).
2. Stream processor đọc log yêu cầu và phát ra **2 message** tới hai stream đầu ra: lệnh trừ tiền (debit) vào partition của tài khoản `A`, và lệnh cộng tiền (credit) vào partition của tài khoản `B`, **cả hai đều mang theo `request_id` gốc**. (Nếu processor này crash và chạy lại từ checkpoint, tính tất định đảm bảo nó phát lại đúng hai lệnh giống hệt).
3. Các processor ở bước sau tiêu thụ stream debit/credit, **khử trùng lặp theo `request_id`** và cập nhật số dư từng tài khoản. (Nếu cần chặn chi tiêu quá số dư, đặt thêm một stream processor phân vùng theo tài khoản `A` để kiểm tra hợp lệ trước khi đưa vào log ở bước 1).

---

## 3. Timeliness and Integrity (Tính kịp thời và Tính toàn vẹn)

Thuật ngữ *consistency* thường đánh đồng hai yêu cầu rất khác nhau cần tách bạch:

| Khái niệm | Định nghĩa | Hệ quả khi vi phạm |
| :--- | :--- | :--- |
| **Timeliness (Tính kịp thời)** | Người dùng nhìn thấy trạng thái mới nhất của hệ thống (ví dụ: linearizability trong CAP, hay read-after-write consistency). | **"Eventual consistency"**: Bất nhất chỉ là *tạm thời*, đợi một lúc rồi đọc lại sẽ hết. |
| **Integrity (Tính toàn vẹn)** | Không mất dữ liệu, không sai lệch/mâu thuẫn dữ liệu; dữ liệu dẫn xuất khớp đúng với dữ liệu nguồn. | **"Perpetual inconsistency"**: Sai lệch *vĩnh viễn* (chờ mãi cũng không tự sửa, phải kiểm tra và sửa thủ công). |

> [!important] Integrity quan trọng hơn Timeliness trong đa số ứng dụng
> Ví dụ sao kê thẻ tín dụng: việc một giao dịch mới quẹt trong 24 giờ qua chưa kịp hiện lên bảng sao kê (thiếu *timeliness*) là bình thường và chấp nhận được. Nhưng sẽ là thảm họa nếu số dư cuối kỳ không bằng tổng các giao dịch cộng số dư đầu kỳ, hoặc tiền bị trừ ở thẻ nhưng không trả cho cửa hàng (vi phạm *integrity*).

### Correctness of dataflow systems
ACID transaction gộp cả *timeliness* và *integrity* vào làm một. Ngược lại, **hệ thống dataflow hướng sự kiện tách rời hai thuộc tính này**: mặc định không đảm bảo *timeliness* (trừ khi client chủ động chờ output stream), nhưng lại bảo vệ **integrity** rất mạnh mẽ không cần distributed transaction, nhờ 4 cơ chế kết hợp:
1. Biểu diễn nội dung lệnh ghi thành **một message duy nhất** để ghi nguyên tử (event sourcing).
2. Dẫn xuất mọi cập nhật trạng thái khác bằng các **hàm biến đổi tất định (deterministic derivation functions)**.
3. Truyền **request ID do client sinh** xuyên suốt mọi tầng xử lý để khử trùng lặp đầu-cuối (idempotence).
4. Lưu giữ **message bất biến** và cho phép tái xử lý (reprocess) khi cần sửa bug.

### Loosely interpreted constraints (Nới lỏng ràng buộc và Giao dịch bù trừ)
Dù ràng buộc duy nhất *chặt* bắt buộc phải có consensus, rất nhiều bài toán thực tế chấp nhận **nới lỏng ràng buộc** miễn là *integrity* được bảo toàn, và sửa sai sau bằng **compensating transaction (giao dịch bù trừ / lời xin lỗi)**:
- **Trùng username / ghế:** Gửi thông báo xin lỗi một trong hai người và mời chọn lại.
- **Bán vượt tồn kho (Kho hàng):** Nhập thêm hàng, xin lỗi khách và tặng mã giảm giá — thực tế quy trình xin lỗi này *vốn dĩ đã phải có* cho trường hợp xe nâng (forklift) làm hỏng hàng trong kho!
- **Hàng không / Khách sạn overbooking:** Cố tình bán vượt chỗ vì dự trù có khách hủy; khi quá tải sẽ hoàn tiền, nâng hạng vé hoặc bố trí khách sạn kế bên.
- **Rút quá số dư (ATM / Ngân hàng):** Tính phí thấu chi (overdraft fee) và giới hạn hạn mức rút mỗi ngày để chặn rủi ro.

### Coordination-avoiding data systems (Hệ thống tránh điều phối đồng bộ)
Kết hợp hai quan sát trên — dataflow giữ được *integrity* không cần atomic commit, và nhiều ứng dụng không cần *timeliness* cho ràng buộc — ta có thể xây dựng **coordination-avoiding data systems**: hoạt động đa trung tâm dữ liệu (multi-leader bất đồng bộ), hiệu năng cao, chịu lỗi tốt, vẫn giữ *integrity* mạnh dù *timeliness* yếu. Ta chỉ cần chèn điều phối đồng bộ ở đúng những điểm mà chi phí "xin lỗi" quá đắt không thể hoàn tác.

---

## 4. Trust, but Verify (Tin tưởng, nhưng phải Kiểm chứng)

Mô hình hệ thống truyền thống thường giả định nhị phân (*binary*): một số lỗi có thể xảy ra (mất mạng, crash), còn một số thứ *không bao giờ* sai (dữ liệu đã `fsync` xuống đĩa, RAM không hỏng, phép nhân CPU luôn đúng). Thực tế mọi thứ mang tính **xác suất**:
- **Lỗi phần cứng:** Bit-flip ngẫu nhiên trong RAM hoặc kỹ thuật tấn công **Rowhammer** (truy cập bộ nhớ theo mẫu đặc biệt làm lật bit ngay cả trên RAM không lỗi vật lý).
- **Lỗi phần mềm:** Ngay cả các DB lão làng như **MySQL** từng có bug làm lọt bản ghi trùng trong unique secondary index, hay **PostgreSQL** serializable isolation từng có bug *write skew*. Code ứng dụng lại càng nhiều bug hơn và thường dùng sai tính năng DB (như weak isolation).

### Don't just blindly trust & A culture of verification
- Kiểm tra tính toàn vẹn dữ liệu gọi là **auditing**. Các hệ thống lưu trữ lớn như **HDFS** và **Amazon S3** không tin tưởng tuyệt đối vào ổ đĩa: chúng chạy tiến trình nền liên tục đọc lại file, so sánh với các replica khác và di dời file hỏng. Tương tự, **phải định kỳ thử khôi phục (restore) từ bản backup**, nếu không bạn sẽ chỉ phát hiện backup hỏng khi đã mất dữ liệu.
- Văn hóa ACID vô tình tạo thói quen "tin mù quáng" vào transaction mà bỏ quên auditing; khi chuyển sang NoSQL hay hệ thống yếu hơn, việc tiếp tục tin mù quáng trở nên cực kỳ nguy hiểm.

### Designing for auditability & End-to-end integrity checks
- Với DB truyền thống chỉ lưu trạng thái mới nhất (mutating in-place), rất khó truy vết *tại sao* một bản ghi bị sửa như vậy (lời gọi logic ứng dụng đã biến mất).
- Với **Event Sourcing**, mọi input là một sự kiện bất biến và mọi trạng thái dẫn xuất đều được tính toán tất định $\rightarrow$ dễ dàng dùng hash kiểm tra log, chạy lại batch/stream processor để đối chiếu (hoặc chạy song song hai nhánh kiểm tra), và hỗ trợ **time-travel debugging**.
- Kiểm tra toàn vẹn nên làm theo kiểu **end-to-end** bao trùm toàn bộ đường ống dẫn xuất (đĩa, mạng, dịch vụ, thuật toán). Liên tục kiểm chứng tự động giúp đội ngũ tự tin thay đổi hệ thống và tiến hóa nhanh hơn.

### Tools for auditable data systems
- Log giao dịch có thể ký định kỳ bằng **Hardware Security Module (HSM)** để chống sửa trộm (nhưng vẫn không đảm bảo dữ liệu đầu vào ban đầu là đúng).
- Công nghệ blockchain / distributed ledger (**Bitcoin, Ethereum, Ripple, Stellar**) đưa ra ý tưởng các replica thuộc các tổ chức không tin tưởng lẫn nhau tự kiểm chứng lẫn nhau qua consensus. Dù Kleppmann hoài nghi về khía cạnh Byzantine fault tolerance và thấy **Proof of Work** (đào Bitcoin) cực kỳ lãng phí năng lượng với thông lượng thấp, các thuật toán kiểm chứng mật mã như **Merkle trees** (đang dùng thực tế trong **Certificate Transparency** để kiểm tra chứng chỉ TLS/SSL) là hướng đi rất đáng theo dõi cho tương lai hệ thống dữ liệu.
