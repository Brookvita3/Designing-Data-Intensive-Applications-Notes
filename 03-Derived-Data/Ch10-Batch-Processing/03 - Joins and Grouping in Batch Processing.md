---
tags:
  - ddia
  - batch-processing
  - joins
  - sort-merge-join
  - map-side-join
  - skew
part: "Part III - Derived Data"
chapter: "Ch10"
status: complete
aliases:
  - Joins and Grouping in Batch Processing
  - Reduce-Side Joins
  - Map-Side Joins
  - Sort-Merge Joins
  - Broadcast Hash Joins
  - Handling Skew
related:
  - "[[Ch10 - Batch Processing]]"
  - "[[02 - MapReduce and Distributed Filesystems]]"
  - "[[01 - Partitioning of Key-Value Data (Key Range vs. Hash)]]"
---

# 03 - Joins and Grouping in Batch Processing

> [!important] Core Principle (Nguyên lý cốt lõi)
> Trong batch processing, **join** đồng nghĩa với việc phân giải toàn bộ mối liên kết trên **toàn tập dữ liệu** (full table scan song song thay vì tra cứu vài bản ghi bằng index như OLTP). Có hai họ thuật toán chính: **Reduce-Side Join (Sort-Merge Join)** không đặt giả định lên dữ liệu đầu vào nhưng tốn chi phí shuffle/sort qua đĩa; ngược lại, **Map-Side Join** (Broadcast Hash, Partitioned Hash, Map-Side Merge) loại bỏ hoàn toàn bước reduce và sort nhưng đòi hỏi giả định chặt chẽ về kích thước hoặc cách phân mảnh/sắp xếp của đầu vào.

---

## 1. Bài toán Join trong Batch Processing

Dữ liệu thường có liên kết (foreign key, document reference, graph edge). Khi cần truy cập đồng thời bản ghi ở cả hai phía của liên kết (chủ yếu là **equi-join**), MapReduce không có khái niệm index như cơ sở dữ liệu mà đọc toàn bộ nội dung các file đầu vào (**full table scan**). Với các tác vụ phân tích tính tổng hợp trên hàng loạt bản ghi, quét song song trên nhiều máy hoàn toàn hợp lý.

Xét bài toán điển hình theo mô hình **star schema**: ghép nhật ký hoạt động người dùng (*fact table* — activity events / clickstream) với cơ sở dữ liệu hồ sơ người dùng (*dimension table* — user database), ví dụ để tính xem nhóm tuổi nào xem URL nào nhiều nhất.

![[fig-10-02.png]]
*Figure 10-2: Phép join giữa nhật ký sự kiện hoạt động người dùng và cơ sở dữ liệu hồ sơ người dùng.*

**Guided Walkthrough theo Figure 10-2:**
- **Bên trái (`User activity events`):** Chỉ chứa `user_id` và hành động (ví dụ `user 105 clicked button ... to load URL ...`, `user 101 posted a response to message ...`) mà không nhúng toàn bộ hồ sơ người dùng vào từng sự kiện vì quá lãng phí.
- **Bên phải (`User database`):** Chứa các cột `user_id`, `email`, `date_of_birth` (ví dụ `101` → `beth@foo.com`, `1952-06-29`; `105` → `flavio@foo.com`, `1971-05-05`).
- Các mũi tên nối `user 105` và `user 101` sang đúng hàng tương ứng bên `User database`.

> [!warning] Tại sao KHÔNG query trực tiếp Remote Database trong vòng lặp?
> 1. **Độ trễ mạng (RTT):** Gửi request ngẫu nhiên qua mạng cho từng sự kiện khiến throughput tụt thảm hại.
> 2. **Cache kém hiệu quả & quá tải DB:** Chạy song song nhiều task dễ đánh sập production database.
> 3. **Mất tính tất định (Nondeterministic):** Dữ liệu ở DB từ xa có thể thay đổi trong lúc job đang chạy.
> **Giải pháp:** Dùng quy trình **ETL** trích xuất bản sao (snapshot) của `User database` từ backup đưa vào **cùng hệ thống tệp phân tán (HDFS)** với log sự kiện để tính toán cục bộ.

---

## 2. Reduce-Side Joins và Grouping

### Sort-Merge Join & Secondary Sort (Figure 10-3)

Để join hai tập dữ liệu nằm trong HDFS, ta dùng hai nhóm mapper khác nhau cùng xuất ra khóa join là `user_id`:

![[fig-10-03.png]]
*Figure 10-3: Phép sort-merge join phía reducer theo `user_id`. Nếu đầu vào được phân mảnh thành nhiều file, mỗi file có thể được xử lý song song bởi nhiều mapper.*

**Guided Walkthrough theo Figure 10-3:**
1. **Hai nhánh Mapper bên trái:**
   - `User activity mapper` đọc các dòng như `user 104 loaded URL /x`, `user 173 loaded URL /y`, `user 104 loaded URL /z` và xuất ra `104 -> url: /x`, `104 -> url: /z`, `173 -> url: /y`.
   - `User database mapper` đọc các bản ghi như `{user_id: 103, email: devaraj@example.net, date_of_birth: 1947-12-18}` và `{user_id: 104, ... 1989-01-30}`, xuất ra `104 -> dob: 1989` và `103 -> dob: 1947`.
2. **Partitioning & Sorting tới các Reducer bên phải:**
   - `Reducer partition 1 (even-numbered user IDs)` nhận toàn bộ dữ liệu có ID chẵn (`104`): `104 -> dob: 1989, url: /x, url: /z`.
   - `Reducer partition 2 (odd-numbered user IDs)` nhận toàn bộ dữ liệu có ID lẻ (`103`, `173`).
3. **Secondary Sort & Kết quả tại Reducer:**
   - Framework có thể sắp xếp phụ (**secondary sort**) để đảm bảo bản ghi từ `User database` (`dob: 1989`) **luôn đứng đầu tiên**, theo sau là các activity events theo thứ tự timestamp.
   - Nhờ vậy, `reducer` chỉ cần giữ **duy nhất 1 bản ghi user** trong biến cục bộ (tốn rất ít RAM, không gọi mạng) rồi duyệt qua các URL để xuất ra `{url: /x, dob: 1989}` và `{url: /z, dob: 1989}`.

### Đưa dữ liệu liên quan về cùng một chỗ (Bringing Related Data Together)
- Trong mô hình này, mapper giống như đang **"gửi message"** cho reducer, với **key đóng vai trò như địa chỉ đích**.
- MapReduce tách biệt hoàn toàn **giao tiếp mạng vật lý & xử lý lỗi từng phần (partial failures)** khỏi **logic xử lý nghiệp vụ**: reducer là một đoạn code đơn luồng đơn giản xử lý dữ liệu đã xếp sẵn ngay trước mặt; nếu node khác sập, framework tự động retry task mà code ứng dụng không cần biết.

### GROUP BY và Sessionization
Mẫu "gom dữ liệu cùng key về một chỗ" cũng chính là cách triển khai `GROUP BY` trong SQL:
- Đếm số bản ghi (`COUNT(*)`), tính tổng (`SUM(fieldname)`), hoặc lấy top `k`.
- **Sessionization:** Khi log của một người dùng bị phân tán qua nhiều web server, đặt `session cookie` hoặc `user_id` làm grouping key sẽ gom toàn bộ chuỗi hành động của một phiên về cùng một reducer (phục vụ A/B testing, đo lường hiệu quả marketing).

### Xử lý Skew (Hot Keys / Linchpin Objects)
Mẫu gom mọi bản ghi cùng key về một reducer sẽ sụp đổ khi gặp **linchpin objects** (hoặc **hot keys**), ví dụ người nổi tiếng trên mạng xã hội có hàng triệu người theo dõi/bình luận. Một reducer gánh toàn bộ hot key sẽ trở thành **hot spot / straggler**, kéo chậm toàn bộ workflow vì job sau phải chờ reducer chậm nhất hoàn tất.

Các kỹ thuật khắc phục skew:
- **Pig (`skewed join`):** Chạy một *sampling job* trước để phát hiện hot key; khi join thật, gửi các bản ghi thuộc hot key tới **một trong nhiều reducer được chọn ngẫu nhiên** (thay vì băm tất định), đồng thời **nhân bản (replicate)** bản ghi tương ứng từ phía đầu vào còn lại tới tất cả các reducer đó.
- **Crunch (`sharded join`):** Cơ chế tương tự nhưng yêu cầu khai báo tường minh danh sách hot key thay vì chạy sampling job.
- **Hive (`skewed join optimization`):** Khai báo hot key trong metadata của bảng, lưu dữ liệu hot key vào file riêng và tự động dùng **map-side join** cho riêng các hot key đó.
- **Grouping & Aggregation 2 giai đoạn (Two-stage aggregation):** Giai đoạn 1 gửi bản ghi của hot key tới các reducer ngẫu nhiên để tổng hợp cục bộ thành giá trị gọn nhẹ; giai đoạn 2 gộp các kết quả trung gian đó lại thành một kết quả duy nhất cho mỗi key.

---

## 3. Map-Side Joins (Join ngay tại Mapper)

Reduce-side join tổng quát vì không đặt giả định lên đầu vào, nhưng chi phí sort, copy qua mạng và merge rất đắt (dữ liệu có thể phải ghi xuống đĩa nhiều lần tùy bộ đệm RAM). Nếu đầu vào thỏa mãn một số điều kiện nhất định, ta có thể chạy job **chỉ có mapper (không reducer, không sort)**: mỗi mapper đọc một block đầu vào và ghi thẳng ra một file kết quả.

### 1. Broadcast Hash Join
- **Điều kiện:** Join một tập dữ liệu **lớn** với một tập dữ liệu **nhỏ** (nhỏ đến mức chứa vừa trong RAM của mỗi mapper).
- **Cơ chế:** Khi khởi động, mỗi map task (ứng với mỗi block của tập dữ liệu lớn) đọc toàn bộ tập dữ liệu nhỏ nạp vào một **in-memory hash table**, sau đó quét tuần tự qua tập dữ liệu lớn và tra cứu từng bản ghi trong hash table. (Có thể chứa nhiều giá trị trùng key trong hash table nếu quan hệ không phải 1-1).
- **Tên gọi trong các hệ thống:** Pig gọi là *replicated join*, Hive gọi là *MapJoin*, ngoài ra có trong Cascading, Crunch, và query engine **Impala**.
- **Biến thể trên đĩa cục bộ:** Thay vì nạp hết vào RAM, lưu tập nhỏ vào một **read-only index trên đĩa cục bộ** (như **PalDB** của LinkedIn) — các phần hay dùng sẽ nằm sẵn trong **OS page cache**, cho tốc độ tra cứu gần tương đương in-memory hash table mà không bị giới hạn bởi dung lượng RAM.

### 2. Partitioned Hash Join
- **Điều kiện:** Cả hai tập dữ liệu đầu vào đều được **phân mảnh giống hệt nhau** (cùng số lượng partition, dùng cùng key và cùng hàm băm — ví dụ cùng chia thành 10 partition theo chữ số cuối của `user_id`).
- **Cơ chế:** Mapper số `3` chỉ cần nạp phần dữ liệu `user_id` kết thúc bằng `3` vào hash table rồi quét phần sự kiện có `user_id` kết thúc bằng `3`. Lượng RAM cần cho hash table giảm đi theo số partition.
- **Tên gọi:** Hive gọi là **bucketed map join** (thường khả thi khi các job MapReduce trước đó đã tạo sẵn dữ liệu phân mảnh kiểu này).

### 3. Map-Side Merge Join
- **Điều kiện:** Cả hai đầu vào không chỉ **phân mảnh giống nhau**, mà còn **đã được sắp xếp sẵn theo cùng một key**.
- **Cơ chế:** Không cần vừa RAM nữa; mapper đọc tăng dần cả hai file cùng lúc theo thứ tự key tăng dần và gộp (merge) các bản ghi khớp key — y hệt việc reducer vẫn làm. (Thường dùng khi dữ liệu đã được các job trước phân mảnh & sắp xếp sẵn để phục vụ nhiều mục đích khác nhau).

### Ảnh hưởng tới Workflow Downstream & Metadata
- Output của **reduce-side join** được phân mảnh và sắp xếp theo **join key**.
- Output của **map-side join** giữ nguyên cách phân mảnh và sắp xếp của **tập dữ liệu lớn** (vì mỗi block của tập lớn khởi tạo một map task).
- Do đó, để tối ưu chiến lược join, ngoài định dạng mã hóa và tên thư mục, hệ thống phải nắm rõ **số partition, khóa phân mảnh và thứ tự sắp xếp** — metadata vật lý này trong hệ sinh thái Hadoop thường được quản lý bởi **HCatalog** và **Hive metastore**.
