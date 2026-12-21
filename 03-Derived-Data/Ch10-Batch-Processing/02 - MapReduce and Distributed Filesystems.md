---
tags:
  - ddia
  - batch-processing
  - mapreduce
  - hdfs
  - distributed-filesystem
  - shuffle
part: "Part III - Derived Data"
chapter: "Ch10"
status: complete
aliases:
  - MapReduce and Distributed Filesystems
  - HDFS
  - MapReduce Job Execution
  - MapReduce Workflows
related:
  - "[[Ch10 - Batch Processing]]"
  - "[[01 - Batch Processing with Unix Tools]]"
  - "[[03 - Joins and Grouping in Batch Processing]]"
  - "[[02 - SSTables and LSM-Trees]]"
  - "[[Ch05 - Replication]]"
  - "[[Ch06 - Partitioning]]"
---

# 02 - MapReduce and Distributed Filesystems

> [!important] Core Principle (Nguyên lý cốt lõi)
> **MapReduce** giống như các công cụ Unix được phân tán ra hàng nghìn máy: mỗi job đọc đầu vào từ một **hệ thống tệp phân tán (như HDFS)** mà không sửa đổi dữ liệu gốc, áp dụng hai hàm callback phi trạng thái (**Mapper** và **Reducer**), và tự động thực hiện bước **partition + sort + copy (shuffle)** ở giữa để đưa các bản ghi cùng khóa về một nơi xử lý.

---

## 1. Hệ thống tệp phân tán (Distributed Filesystems) & HDFS

Khác với Unix tools dùng `stdin`/`stdout`, MapReduce đọc và ghi file trên hệ thống tệp phân tán:
- **HDFS (Hadoop Distributed File System):** Phiên bản mã nguồn mở tái hiện **Google File System (GFS)**. Các hệ thống tương tự gồm **GlusterFS**, **Quantcast File System (QFS)**, và các dịch vụ object storage như **Amazon S3**, **Azure Blob Storage**, **OpenStack Swift**.
- **Shared-Nothing vs. Shared-Disk:**
  - *Shared-disk* (NAS, SAN) dùng tủ lưu trữ tập trung với phần cứng chuyên dụng và mạng đặc thù như Fibre Channel.
  - *Shared-nothing* (HDFS) chỉ dùng các máy chủ phổ thông gắn đĩa cục bộ kết nối qua mạng datacenter thông thường, chi phí thấp hơn rất nhiều cho cùng dung lượng.
- **Kiến trúc HDFS:**
  - Một tiến trình **daemon** chạy trên mỗi máy, mở dịch vụ mạng cho phép các node khác truy cập file block lưu trên đĩa máy đó.
  - Máy chủ trung tâm **NameNode** theo dõi vị trí lưu trữ của từng file block trên toàn cụm.
  - **Chịu lỗi (Fault tolerance):** Các block được nhân bản trên nhiều máy (full replication như [[Ch05 - Replication]]) hoặc dùng mã xóa **erasure coding** như **Reed–Solomon** (giống RAID qua mạng, tốn ít dung lượng lưu trữ dự phòng hơn).
  - *Lưu ý về Data Locality:* HDFS cho phép lập lịch tác vụ tính toán chạy ngay trên máy đang giữ bản sao file, giảm tải băng thông mạng. Object store thường tách rời lưu trữ và tính toán; và nếu dùng **erasure coding**, lợi thế locality cũng mất đi vì phải gom dữ liệu từ nhiều máy mới tái tạo được file gốc.
- **Quy mô thực tế:** Các cụm HDFS lớn nhất vận hành trên **hàng chục nghìn máy** với tổng dung lượng lưu trữ lên tới **hàng trăm petabytes**.

---

## 2. Thực thi một MapReduce Job (MapReduce Job Execution)

Mẫu xử lý của MapReduce ánh xạ trực tiếp từ ví dụ phân tích log trong [[01 - Batch Processing with Unix Tools]]:
1. Đọc tập file đầu vào và tách thành các bản ghi (ví dụ tách theo `\n` — do *input format parser* đảm nhiệm).
2. Gọi hàm **Mapper** để trích xuất cặp `(key, value)` từ mỗi bản ghi (tương đương `awk '{print $7}'` lấy URL làm key, value rỗng).
3. **Sắp xếp (Sort)** toàn bộ cặp `(key, value)` theo key (bước này là **ngầm định** trong MapReduce, tương đương lệnh `sort` đầu tiên).
4. Gọi hàm **Reducer** để duyệt qua các cặp đã sắp xếp có cùng key đứng cạnh nhau (tương đương `uniq -c`).

### Giao diện lập trình (Mapper & Reducer Callbacks)
- **Mapper:** Được gọi một lần cho mỗi bản ghi đầu vào; sinh ra 0, 1 hoặc nhiều cặp `(key, value)`. Mapper **không giữ trạng thái (stateless)** giữa các bản ghi, nên mỗi bản ghi được xử lý độc lập.
- **Reducer:** Framework gom toàn bộ value có cùng key và gọi reducer với một **iterator** duyệt qua tập value đó để sinh ra bản ghi đầu ra. Nếu cần bước sắp xếp thứ hai (như `sort -r -n` xếp hạng URL), ta phải viết một MapReduce job thứ hai nối tiếp.
- Triển khai: Trong Hadoop là các class Java; trong MongoDB/CouchDB là các hàm JavaScript; cũng có thể dùng công cụ Unix làm mapper/reducer (Hadoop Streaming).

### Thực thi phân tán & Giai đoạn Shuffle (Figure 10-1)

Khác biệt lớn nhất so với Unix pipeline là MapReduce tự động song song hóa trên nhiều máy dựa trên **partitioning** ([[Ch06 - Partitioning]]). Sơ đồ dưới đây minh họa toàn bộ luồng dữ liệu của một job gồm 3 mapper và 3 reducer.

![[fig-10-01.png]]
*Figure 10-1: Một MapReduce job với ba mapper và ba reducer.*

**Guided Walkthrough theo Figure 10-1:**
1. **Phân mảnh đầu vào & Data Locality (Bên trái — `HDFS input directory`):** Đầu vào là một thư mục HDFS chia thành 3 file/block kích thước hàng trăm MB (`m 1`, `m 2`, `m 3`), tương ứng với `Map task 1`, `Map task 2`, `Map task 3`. Scheduler ưu tiên đặt mỗi map task lên đúng máy đang chứa bản sao của block đó (**putting the computation near the data**), copy mã thực thi (ví dụ file JAR) tới máy đó rồi chạy `Mapper`.
2. **Phân mảnh & Sắp xếp cục bộ tại Mapper:** Số lượng reduce task (ở đây là 3: `Reduce task 1..3`) do người viết job cấu hình (có thể khác số map task). Mỗi mapper băm key (`hash(key)`) để chia output thành 3 phân mảnh tương ứng cho từng reducer (`m 1, r 1`, `m 1, r 2`, `m 1, r 3` tại Map task 1; tương tự cho Map task 2 và 3), rồi ghi ra đĩa cục bộ thành các file **đã sắp xếp** (kỹ thuật tương tự [[02 - SSTables and LSM-Trees]]).
3. **Shuffle (Các mũi tên đan chéo ở giữa):** Khi một mapper hoàn tất, scheduler báo cho các reducer kết nối tới từng mapper để tải về phần dữ liệu thuộc phân mảnh của mình (ví dụ `Reduce task 1` nhận `m 1, r 1`, `m 2, r 1`, `m 3, r 1`). Quá trình phân mảnh theo reducer, sắp xếp và copy từ mapper sang reducer được gọi là **shuffle** (thuật ngữ dễ gây hiểu nhầm vì không hề có yếu tố ngẫu nhiên).
4. **Merge & Reduce (Bên phải — `HDFS output directory`):** Mỗi reduce task dùng bộ `merge` gộp các file đã sắp xếp từ các mapper lại mà vẫn bảo toàn thứ tự key, nhờ đó các bản ghi cùng key đứng kề nhau. Hàm `Reducer` nhận từng key kèm iterator quét tuần tự qua tất cả value (kể cả khi chúng không vừa hết trong RAM) và ghi kết quả cuối cùng (`r 1`, `r 2`, `r 3`) ra `HDFS output directory` (thường lưu một bản trên đĩa cục bộ của máy reducer và nhân bản sang các máy khác).

---

## 3. MapReduce Workflows (Chuỗi công việc liên hoàn)

Một MapReduce job đơn lẻ bị giới hạn khả năng giải quyết bài toán (ví dụ: không thể vừa đếm lượt xem theo URL vừa xếp hạng Top URL phổ biến nhất trong 1 job vì cần 2 lần sort). Do đó, thực tế thường ghép nhiều job thành **workflow**:

- **Nối dây qua tên thư mục HDFS:** Hadoop MapReduce không có cơ chế pipeline trực tiếp giữa các job; job trước ghi ra một thư mục HDFS định sẵn và job sau đọc thư mục đó làm đầu vào. Với framework, chúng là hai job độc lập (giống chuỗi lệnh ghi ra file tạm hơn là Unix pipe dùng buffer nhỏ trong RAM).
- **Ngữ nghĩa All-or-Nothing:** Output của một batch job chỉ được coi là hợp lệ khi **toàn bộ job thành công** (MapReduce hủy bỏ kết quả dở dang nếu job thất bại). Vì vậy, job sau chỉ được phép chạy khi các job tiền nhiệm đã hoàn tất thành công.
- **Công cụ điều phối & ngôn ngữ bậc cao:**
  - *Workflow schedulers:* **Oozie**, **Azkaban**, **Luigi**, **Airflow**, **Pinball** — rất cần thiết khi hệ thống gợi ý (recommendation systems) thường có tới **50 đến 100 MapReduce jobs** phụ thuộc lẫn nhau giữa nhiều team.
  - *Higher-level tools:* **Pig**, **Hive**, **Cascading**, **Crunch**, **FlumeJava** tự động biên dịch các phép xử lý thành chuỗi nhiều MapReduce stage nối sẵn với nhau.
