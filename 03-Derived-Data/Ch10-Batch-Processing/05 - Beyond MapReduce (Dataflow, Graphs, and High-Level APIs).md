---
tags:
  - ddia
  - batch-processing
  - dataflow-engines
  - spark
  - flink
  - pregel
  - declarative-apis
part: "Part III - Derived Data"
chapter: "Ch10"
status: complete
aliases:
  - Beyond MapReduce
  - Dataflow Engines
  - Materialization of Intermediate State
  - Pregel Processing Model
  - High-Level APIs and Languages
related:
  - "[[Ch10 - Batch Processing]]"
  - "[[02 - MapReduce and Distributed Filesystems]]"
  - "[[04 - Batch Outputs and Hadoop vs. Distributed Databases]]"
  - "[[07 - Column-Oriented Storage and Compression]]"
---

# 05 - Beyond MapReduce (Dataflow, Graphs, and High-Level APIs)

> [!important] Core Principle (Nguyên lý cốt lõi)
> MapReduce rất bền bỉ trên môi trường đa người dùng hay bị preempt, nhưng việc tự viết API gốc rất cực nhọc và mô hình thực thi của nó chậm do **materialization trạng thái trung gian ra HDFS** sau mỗi job. Các **Dataflow Engines** (**Spark**, **Tez**, **Flink**) giải quyết điểm nghẽn này bằng cách nối các **operators** thành một job duy nhất, truyền dữ liệu dạng pipeline và phục hồi lỗi bằng **recomputation** (đòi hỏi tính tất định). Song song đó, mô hình **Pregel (BSP)** tối ưu cho thuật toán đồ thị lặp, và các **High-Level Declarative APIs** đang kéo batch engine tiến gần lại hiệu năng của MPP databases.

---

## 1. Materialization of Intermediate State & Dataflow Engines

Trong một workflow MapReduce (như hệ thống gợi ý gồm 50–100 jobs), việc ghi kết quả trung gian ra file trên HDFS gọi là **materialization**. Việc này hợp lý nếu dataset đầu ra được công bố rộng rãi cho nhiều team dùng chung, nhưng lại rất lãng phí nếu file đó chỉ làm cầu nối nội bộ giữa hai công đoạn của cùng một team.

### 3 nhược điểm của Materialization kiểu MapReduce (so với Unix Pipes)
1. **Phải chờ toàn bộ stage trước hoàn thành:** Job sau không thể bắt đầu cho đến khi *mọi* task của job trước xong xuôi; một vài **straggler tasks** (do skew hoặc tải máy khác nhau) sẽ kéo chậm toàn bộ chuỗi. (Unix pipes chạy các tiến trình song song và truyền dữ liệu tăng dần qua buffer nhỏ trong RAM).
2. **Mapper dư thừa:** Nhiều mapper chỉ đọc lại file vừa được reducer ghi ra để chuẩn bị phân mảnh/sắp xếp cho bước kế tiếp, trong khi lẽ ra có thể gộp thẳng vào reducer trước đó.
3. **Lãng phí I/O & nhân bản:** Ghi dữ liệu tạm thời ra HDFS đồng nghĩa với việc phải nhân bản nó qua nhiều node qua mạng và ghi đĩa trên từng bản sao.

### Dataflow Engines: Spark, Tez, Flink
Kế thừa từ các hệ thống nghiên cứu như **Dryad** và **Nephele**, các **dataflow engines** (**Apache Spark**, **Apache Tez**, **Apache Flink**) xử lý **toàn bộ workflow như một job duy nhất**, mô hình hóa tường minh luồng dữ liệu qua các hàm tổng quát gọi là **operators** thay vì ép luân phiên Map–Reduce cứng nhắc:

- **Kết nối linh hoạt giữa các Operators:**
  - *Repartition + Sort theo key* (như MapReduce shuffle — dùng cho sort-merge join và grouping).
  - *Repartition cùng cách nhưng bỏ qua Sort* (tối ưu cho partitioned hash join vì bảng băm không cần thứ tự).
  - *Broadcast* đầu ra của một operator tới toàn bộ partition của operator kế tiếp (cho broadcast hash join).
- **6 ưu điểm vượt trội so với MapReduce:**
  1. Chỉ sắp xếp ở những chỗ thực sự cần thiết thay vì mặc định sort giữa mọi bước.
  2. Loại bỏ các map task dư thừa bằng cách gộp thẳng vào reduce operator trước đó.
  3. Scheduler có cái nhìn toàn cục về phụ thuộc dữ liệu để tối ưu **locality** (đặt task tiêu thụ cùng máy với task sản xuất, trao đổi qua **shared memory buffer** thay vì qua mạng).
  4. Trạng thái trung gian chỉ cần giữ trong **RAM hoặc đĩa cục bộ**, giảm mạnh I/O so với ghi nhân bản ra HDFS.
  5. **Pipelined execution** (đặc biệt ở Flink): operator sau có thể chạy ngay khi có dữ liệu đầu vào mà không cần chờ stage trước hoàn tất toàn bộ (trừ các toán tử buộc phải gom đủ dữ liệu như `sort`).
  6. **Tái sử dụng tiến trình JVM** cho các operator mới, tránh chi phí khởi tạo JVM cho từng task như MapReduce.
- **Khả năng chuyển đổi:** Code viết bằng Pig, Hive, Cascading có thể chuyển từ MapReduce sang chạy trên **Tez** (thư viện mỏng dùng chung YARN shuffle service) hoặc **Spark** chỉ bằng thay đổi cấu hình mà không cần sửa code. Spark và Flink là các framework đầy đủ tự quản lý tầng mạng, scheduler và API.

### Fault Tolerance trong Dataflow Engines
Vì không ghi trạng thái trung gian ra HDFS, khi một máy sập làm mất trạng thái trung gian, Spark/Flink/Tez **tính toán lại (recompute)** từ dữ liệu còn sẵn (stage trung gian trước đó hoặc dữ liệu gốc trên HDFS):
- **Spark** dùng trừu tượng **Resilient Distributed Dataset (RDD)** để lưu vết phả hệ (*ancestry*) của dữ liệu (biết nó được tạo từ partition nào qua chuỗi operator nào).
- **Flink** định kỳ **checkpoint** trạng thái của operator để khôi phục nhanh khi gặp lỗi.

> [!warning] Yêu cầu tính tất định (Deterministic Operators)
> Nếu một phần dữ liệu bị mất đã kịp gửi sang operator downstream, việc tính lại phải cho ra **kết quả giống hệt lần trước**. Nếu operator có tính **nondeterministic** (ví dụ: duyệt hash table theo thứ tự không xác định, dùng số ngẫu nhiên không cố định seed, đọc đồng hồ hệ thống hoặc nguồn ngoài), dữ liệu mới sẽ mâu thuẫn với dữ liệu cũ đã gửi đi, buộc hệ thống phải **kill và chạy lại cả các operator downstream** (cascading faults). Tuy vậy, nếu dữ liệu trung gian rất nhỏ so với đầu vào hoặc phép tính quá nặng CPU, materialize ra file vẫn rẻ hơn recompute.

---

## 2. Đồ thị và Xử lý lặp (Graphs and Iterative Processing)

> [!note] Tránh nhầm lẫn thuật ngữ DAG vs. Graph Processing
> Dataflow engines (Spark, Flink, Tez) sắp xếp các *operators* thành một **Directed Acyclic Graph (DAG)** để mô tả luồng thực thi trên dữ liệu dạng bảng/tuple. Trong khi đó, **graph processing** là xử lý dữ liệu mà *bản thân dữ liệu* có cấu trúc đồ thị (đỉnh và cạnh).

Nhiều thuật toán đồ thị (như **PageRank** xếp hạng trang web, hay **transitive closure** như Figure 2-6 trong Chương 2) cần duyệt cạnh và lan truyền thông tin lặp đi lặp lại cho tới khi hội tụ hoặc hết cạnh. MapReduce thuần chỉ quét dữ liệu **1 lượt**, nên nếu dùng scheduler bên ngoài chạy lặp đi lặp lại từng vòng MapReduce sẽ cực kỳ kém hiệu quả vì vòng nào cũng phải đọc lại và ghi lại toàn bộ đồ thị bất kể chỉ có một phần nhỏ thay đổi.

### Mô hình Pregel / Bulk Synchronous Parallel (BSP)
Được phổ biến qua bài báo **Pregel** của Google và triển khai trong **Apache Giraph**, **Spark GraphX**, **Flink Gelly**:
- Tư duy **"thinking like a vertex"**: Mỗi đỉnh (vertex) gửi **message** tới đỉnh khác dọc theo cạnh qua từng vòng đồng bộ cố định (**iterations / supersteps**).
- Khác với MapReduce: **đỉnh giữ nguyên trạng thái trong RAM** giữa các vòng lặp, nên ở vòng tiếp theo chỉ cần xử lý các message mới nhận (nhánh đồ thị không có message thì không tốn công tính).
- Gần với **Actor model**, nhưng khác ở chỗ trạng thái đỉnh và message được framework đảm bảo **chịu lỗi, bền vững** và giao hàng theo **từng vòng đồng bộ nghiêm ngặt** (toàn bộ message gửi ở vòng $t$ chắc chắn được giao đúng 1 lần ở vòng $t+1$).

### Fault Tolerance & Parallel Execution trong Graph Processing
- **Chịu lỗi:** Gom lô message gửi qua mạng giúp tăng hiệu năng; framework định kỳ **checkpoint** toàn bộ trạng thái các đỉnh ra lưu trữ bền vững ở cuối một vòng lặp. Nếu node sập, rollback toàn bộ đồ thị về checkpoint gần nhất (hoặc chỉ khôi phục phân mảnh bị mất nếu thuật toán tất định và message được log lại).
- **Nghịch lý hiệu năng phân tán:** Tìm cách phân mảnh đồ thị để các đỉnh giao tiếp nhiều nằm cùng một máy rất khó; thực tế thường băm ngẫu nhiên theo **vertex ID**. Điều này gây ra lượng **giao tiếp mạng liên máy khổng lồ** — tổng dung lượng message truyền qua mạng thường **lớn hơn cả kích thước đồ thị gốc**.
- Do đó, nếu đồ thị vừa trong RAM của một máy đơn (hoặc vừa trên đĩa một máy với framework như **GraphChi**), thuật toán chạy trên **một máy đơn** (thậm chí đơn luồng) thường **nhanh hơn hẳn** xử lý phân tán kiểu Pregel. Chỉ khi đồ thị quá lớn không thể chứa nổi trên một máy thì mới bắt buộc dùng phân tán.

---

## 3. High-Level APIs, Declarative Languages & Chuyên biệt hóa

Viết MapReduce API trực tiếp quá thủ công (phải tự cài đặt cả thuật toán join), nên các ngôn ngữ/API bậc cao ra đời (**Pig**, **Hive**, **Cascading**, **Crunch**, và API của **Spark/Flink** lấy cảm hứng từ **FlumeJava**). Chúng cung cấp các khối lắp ghép kiểu quan hệ (`join`, `group`, `filter`, `aggregate`) và cho phép thao tác tương tác (**interactive shell**) để thử nghiệm nhanh như triết lý Unix.

### Xu hướng chuyển dịch sang ngôn ngữ khai báo (Declarative)
- **Cost-based query optimizer (Hive, Spark, Flink):** Khi phép `join` được viết dưới dạng khai báo thay vì tự code thuật toán, bộ tối ưu có thể phân tích kích thước/phân mảnh đầu vào để tự động chọn giữa sort-merge join, broadcast hash join hay partitioned hash join, thậm chí đảo thứ tự join để giảm thiểu dữ liệu trung gian.
- **Kết hợp tốt nhất cả hai thế giới:**
  - Giữ lại ưu thế chạy **code tùy ý** thông qua callback (dùng trực tiếp hệ sinh thái thư viện Maven, npm, Rubygems cho NLP, phân tích ảnh, thống kê — điều mà UDF trong MPP database làm rất gượng gạo).
  - Đưa các thao tác đơn giản (`filter`, chọn cột `select`) về dạng **khai báo** để tránh chi phí gọi hàm trên từng bản ghi, cho phép tận dụng **lưu trữ cột (columnar storage)**, **vectorized execution** (vòng lặp sát nhau thân thiện CPU cache), và **biên dịch mã máy/bytecode** (**Spark** sinh JVM bytecode, **Impala** dùng **LLVM** sinh native code).

### Chuyên biệt hóa theo lĩnh vực & Sự hội tụ
Bên cạnh BI truyền thống, các batch engine mở rộng mạnh sang thư viện thuật toán tái sử dụng cho:
- **Machine learning & thống kê:** **Apache Mahout** (trên MapReduce, Spark, Flink) và **MADlib** (chạy ngay bên trong MPP database **Apache HAWQ**).
- **Thuật toán không gian & tìm kiếm gần đúng:** *k*-nearest neighbors (độ tương đồng đa chiều), đối sánh chuỗi gần đúng trong phân tích hệ gen (genome analysis).

Kết quả là **batch processing frameworks** (ngày càng có nhiều toán tử khai báo và tối ưu truy vấn) và **MPP databases** (ngày càng dễ lập trình và mở rộng) đang hội tụ dần về một hình thái chung: các hệ thống lưu trữ và xử lý dữ liệu quy mô lớn.
