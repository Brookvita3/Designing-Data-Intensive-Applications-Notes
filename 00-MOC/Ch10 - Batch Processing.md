---
tags:
  - ddia
  - moc
  - batch-processing
  - mapreduce
  - spark
  - flink
  - derived-data
part: "Part III - Derived Data"
chapter: "Ch10"
status: complete
aliases:
  - Chapter 10
  - Batch Processing
related:
  - "[[DDIA - Master Index]]"
  - "[[Ch09 - Consistency and Consensus]]"
  - "[[Ch11 - Stream Processing]]"
---

# Chapter 10: Batch Processing

> [!important] Bức tranh toàn cảnh (The Big Picture)
> Bước sang **Part III — Derived Data**, trọng tâm dịch chuyển từ *systems of record* (dữ liệu gốc) sang **dữ liệu phái sinh (derived data)**: đọc dữ liệu đầu vào bất biến và hữu hạn (**bounded**), biến đổi hàng loạt để tạo ra các cấu trúc dữ liệu mới (search index, bảng gợi ý ML, báo cáo tổng hợp). Từ triết lý **Unix tools** trên một máy đến **MapReduce/HDFS** và các **Dataflow Engines** hiện đại (**Spark**, **Tez**, **Flink**), batch processing đạt được khả năng chịu lỗi mạnh mẽ và thông lượng khổng lồ bằng cách loại bỏ side effects, phân mảnh dữ liệu và tách biệt logic xử lý khỏi giao tiếp mạng.

---

## Danh sách 5 Note chuyên sâu của Chương 10

1. [[01 - Batch Processing with Unix Tools]]
   *Phân biệt 3 kiểu hệ thống (Services / Batch / Stream), bài toán phân tích nginx log bằng chuỗi Unix pipes (`awk | sort | uniq -c | sort -r -n | head`), so sánh **In-memory Hash Table vs. External Sort (GNU Coreutils)**, và 3 trụ cột của **Triết lý Unix** (giao diện đồng nhất, tách biệt logic & wiring I/O, tính minh bạch & đầu vào bất biến).*
2. [[02 - MapReduce and Distributed Filesystems]]
   *Kiến trúc shared-nothing của **HDFS** (NameNode, replication vs. erasure coding), thực thi **MapReduce** phân tán (Figure 10-1 — Data locality, Mapper, Partition + Sort + Shuffle, Merge, Reducer), và ghép chuỗi nhiều job qua thư mục HDFS với workflow schedulers (Oozie, Azkaban, Luigi, Airflow, Pinball).*
3. [[03 - Joins and Grouping in Batch Processing]]
   *Full table scan vs. index lookup, **Reduce-Side Sort-Merge Join** với *Secondary Sort* (Figure 10-2 & Figure 10-3), `GROUP BY` & *sessionization*, xử lý **Skew / Hot keys** (Pig skewed join, Crunch sharded join, Hive optimization, two-stage aggregation), và 3 kiểu **Map-Side Joins** (Broadcast Hash, Partitioned Hash, Map-Side Merge).*
4. [[04 - Batch Outputs and Hadoop vs. Distributed Databases]]
   *Đầu ra của batch workflows (search index Lucene/Solr, bulk-load key-value stores Voldemort/Terrapin/ElephantDB/HBase), triết lý **Human Fault Tolerance**, và so sánh **Hadoop vs. MPP Databases** qua 3 trục: đa dạng lưu trữ (*data lake / schema-on-read / sushi principle*), đa dạng mô hình xử lý, và chịu lỗi cho môi trường **preemption** kiểu Google Borg.*
5. [[05 - Beyond MapReduce (Dataflow, Graphs, and High-Level APIs)]]
   *Nhược điểm của **materialization** trạng thái trung gian ra HDFS, **Dataflow Engines** (**Spark**, **Tez**, **Flink** — operators, pipelined execution, phục hồi bằng recomputation & yêu cầu tính tất định), xử lý đồ thị lặp **Pregel / BSP** (Giraph, GraphX, Gelly vs. single-machine GraphChi), và xu hướng **High-Level Declarative APIs** (cost-based optimizer, columnar, vectorized execution, LLVM/JVM codegen).*

---

## Tổng kết Chương 10 (Chapter Summary — Theo mạch sách DDIA)

Trong chương này, chúng ta đã khám phá chủ đề **batch processing** — bắt đầu từ các công cụ Unix quen thuộc như `awk`, `grep`, `sort` và thấy cách triết lý thiết kế của chúng được kế thừa vào **MapReduce** cũng như các **dataflow engines** hiện đại: đầu vào bất biến, đầu ra sẵn sàng làm đầu vào cho một chương trình khác, và giải quyết bài toán lớn bằng cách ghép nối các công cụ nhỏ *"làm tốt một việc"*.

Nếu trong thế giới Unix, giao diện đồng nhất là file và pipe, thì trong MapReduce đó là **hệ thống tệp phân tán (HDFS)**. Các dataflow engines sau này bổ sung cơ chế truyền dữ liệu dạng pipe để tránh ghi trạng thái trung gian ra HDFS, nhưng đầu vào gốc và đầu ra cuối cùng của một job vẫn thường nằm trên HDFS.

### 1. Hai bài toán cốt lõi của Distributed Batch Frameworks
- **Partitioning ([[02 - MapReduce and Distributed Filesystems]], [[03 - Joins and Grouping in Batch Processing]]):**
  - Trong MapReduce, mapper được phân mảnh theo từng block file đầu vào; output của mapper được tái phân mảnh, sắp xếp và gộp vào số lượng reducer cấu hình trước nhằm **đưa toàn bộ dữ liệu liên quan (cùng key) về cùng một chỗ**.
  - Các dataflow engine hậu MapReduce tránh sắp xếp khi không cần thiết, nhưng vẫn áp dụng cùng nguyên lý phân mảnh.
- **Fault tolerance ([[04 - Batch Outputs and Hadoop vs. Distributed Databases]], [[05 - Beyond MapReduce (Dataflow, Graphs, and High-Level APIs)]]):**
  - MapReduce ghi đĩa thường xuyên giúp khôi phục từng task lỗi độc lập mà không chạy lại cả job (rất phù hợp khi bị preempt thường xuyên), nhưng làm chậm tốc độ khi không có lỗi.
  - Dataflow engines hạn chế materialization và giữ nhiều dữ liệu trong RAM hơn, đánh đổi bằng việc phải **tính toán lại (recompute)** nhiều hơn khi node sập; các toán tử có **tính tất định (deterministic)** giúp thu hẹp phạm vi cần tính lại.

### 2. Ba thuật toán Join phân tán tiêu biểu
- **Sort-merge joins ([[03 - Joins and Grouping in Batch Processing]]):** Mỗi đầu vào qua mapper trích xuất join key; framework phân mảnh, sắp xếp và gộp để mọi bản ghi cùng key đi tới cùng một lần gọi reducer.
- **Broadcast hash joins ([[03 - Joins and Grouping in Batch Processing]]):** Khi một đầu vào đủ nhỏ để nạp trọn vào hash table trong RAM (hoặc read-only local index), mỗi mapper của đầu vào lớn tải toàn bộ bảng nhỏ đó và quét tuần tự tập lớn để tra cứu.
- **Partitioned hash joins ([[03 - Joins and Grouping in Batch Processing]]):** Nếu cả hai đầu vào đã phân mảnh giống hệt nhau (cùng key, cùng hàm băm, cùng số partition), từng cặp partition được hash join độc lập.

### 3. Ngữ nghĩa tin cậy nhờ mô hình lập trình giới hạn
Các engine xử lý lô phân tán chủ đích giới hạn mô hình lập trình: các hàm callback (mapper, reducer) được giả định là **phi trạng thái (stateless)** và **không có side effects** bên ngoài ngoài đầu ra chỉ định. Nhờ ràng buộc này, framework che giấu hoàn toàn các vấn đề hệ thống phân tán khó nhằn: khi gặp crash hay lỗi mạng, task được **retry an toàn**, kết quả dở dang của task lỗi bị vứt bỏ, và kết quả cuối cùng của job luôn giống hệt như khi không hề có lỗi xảy ra — một đảm bảo mạnh mẽ hơn nhiều so với các dịch vụ trực tuyến ghi trực tiếp vào database.

Đặc trưng phân biệt của batch processing là **đầu vào hữu hạn (bounded)**: kích thước dữ liệu cố định đã biết trước, nên job biết chắc khi nào đã đọc xong toàn bộ đầu vào và kết thúc.

> [!tip] Lời khuyên thực tiễn (Practical Takeaway)
> Đừng bao giờ ghi kết quả từ batch job trực tiếp từng dòng vào production database; hãy xuất ra **file bất biến** và **bulk-load** nguyên tử để bảo toàn *human fault tolerance* và tránh đánh sập hệ thống online. Khi thiết kế pipeline, hãy tận dụng các **High-Level Declarative APIs** (Spark/Flink/Hive) để optimizer tự chọn thuật toán join, và luôn kiểm tra kích thước dữ liệu trước khi phân tán (nhất là với đồ thị).

*(Trong [[Ch11 - Stream Processing]], chúng ta sẽ bỏ giả định đầu vào hữu hạn để bước sang thế giới dữ liệu **unbounded** — nơi các sự kiện đến liên tục không bao giờ kết thúc và bài toán xử lý chuyển sang dòng chảy thời gian thực).*
