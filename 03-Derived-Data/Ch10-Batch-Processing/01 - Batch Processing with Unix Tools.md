---
tags:
  - ddia
  - batch-processing
  - unix-philosophy
  - log-analysis
  - sorting
part: "Part III - Derived Data"
chapter: "Ch10"
status: complete
aliases:
  - Batch Processing with Unix Tools
  - Unix Philosophy
  - Simple Log Analysis
related:
  - "[[Ch10 - Batch Processing]]"
  - "[[02 - MapReduce and Distributed Filesystems]]"
  - "[[02 - SSTables and LSM-Trees]]"
---

# 01 - Batch Processing with Unix Tools

> [!important] Core Principle (Nguyên lý cốt lõi)
> Xử lý theo lô (**batch processing**) là hệ thống ngoại tuyến đọc tập dữ liệu đầu vào hữu hạn (**bounded**), chạy tác vụ biến đổi và xuất ra dữ liệu phái sinh (**derived data**), tối ưu cho **throughput** thay vì *response time*. Trước khi phân tán ra hàng nghìn máy với MapReduce, các công cụ dòng lệnh **Unix** đã định hình triết lý thiết kế cốt lõi: **giao diện đồng nhất (file/pipe)**, **tách biệt logic xử lý khỏi cách nối dây I/O**, và **đầu vào bất biến (immutable)**.

---

## 1. Phân loại 3 kiểu hệ thống xử lý dữ liệu

Phần lớn các hệ thống trực tuyến (web server, database, cache, search index) vận hành theo mô hình **request/response**. Tuy nhiên, đây không phải cách duy nhất để xây dựng hệ thống dữ liệu. DDIA phân biệt 3 loại hệ thống:

1. **Services (Online systems — Hệ thống trực tuyến):**
   - Chờ request hoặc chỉ thị từ client, xử lý nhanh nhất có thể và trả về response.
   - Thước đo hiệu năng chính: **response time** (độ trễ) và **availability** (tính sẵn sàng — nếu service sập, người dùng thấy lỗi ngay).
2. **Batch processing systems (Offline systems — Hệ thống xử lý theo lô):**
   - Nhận một lượng lớn dữ liệu đầu vào cố định, chạy một **job** để xử lý và tạo ra dữ liệu đầu ra.
   - Thời gian chạy thường kéo dài từ vài phút đến nhiều ngày, không có người dùng ngồi chờ trực tiếp; thường được lập lịch chạy định kỳ (ví dụ mỗi ngày một lần).
   - Thước đo hiệu năng chính: **throughput** (thời gian hoàn tất việc xử lý một tập dữ liệu kích thước xác định).
1. **Stream processing systems (Near-real-time / Nearline systems — Hệ thống xử lý luồng):**
   - Nằm giữa online và offline: tiêu thụ đầu vào và xuất ra đầu ra (không trả lời request), nhưng chạy liên tục trên **các sự kiện vừa xảy ra** thay vì chờ một tập dữ liệu cố định.
   - Nhờ đó đạt độ trễ thấp hơn batch processing (xem [[Ch11 - Stream Processing]]).

> [!note] Bối cảnh lịch sử của Batch Processing
> Xử lý theo lô có lịch sử rất lâu đời: từ máy đục lỗ thống kê **Hollerith** dùng trong Tổng điều tra Dân số Mỹ năm **1890**, đến máy phân loại thẻ cơ điện **IBM** (thập niên 1940–1950) vốn có cơ chế tương đồng kỳ lạ với thuật toán **MapReduce** công bố năm **2004** (được triển khai trong Hadoop, CouchDB, MongoDB). Dù tầm quan trọng của MapReduce đang giảm dần, nó vẫn là mô hình nền tảng để hiểu rõ cách batch processing vận hành trên phần cứng phổ thông.

---

## 2. Phân tích Log đơn giản (Simple Log Analysis)

Xét một web server **nginx** ghi mỗi request thành một dòng vào access log theo định dạng mặc định:

```text
$remote_addr - $remote_user [$time_local] "$request" $status $body_bytes_sent "$http_referer" "$http_user_agent"
```

Ví dụ một dòng log thực tế:
- `216.58.210.78 - - [27/Feb/2015:17:55:11 +0000] "GET /css/typography.css HTTP/1.1" 200 3377 "http://martin.kleppmann.com/" "Mozilla/5.0 ... Chrome/40.0.2214.115 Safari/537.36"`
- Diễn giải: IP `216.58.210.78`, chưa xác thực (`-`), lúc `27/Feb/2015:17:55:11 UTC`, yêu cầu `/css/typography.css`, status `200`, kích thước `3,377 bytes`, referrer `http://martin.kleppmann.com/`.

### Chuỗi lệnh Unix Pipes tìm Top 5 URL phổ biến nhất

```bash
cat /var/log/nginx/access.log |
  awk '{print $7}' |
  sort             |
  uniq -c          |
  sort -r -n       |
  head -n 5
```

Cơ chế từng công đoạn:
- `cat`: đọc file log (viết tường minh để thấy rõ pipeline tuyến tính).
- `awk '{print $7}'`: tách mỗi dòng theo khoảng trắng và lấy trường thứ 7 (requested URL). Có thể sửa nhanh để lọc bỏ file CSS (`'$7 !~ /\.css$/ {print $7}'`) hoặc đếm top IP (`'{print $1}'`).
- `sort`: sắp xếp các URL theo thứ tự bảng chữ cái để các URL giống nhau đứng liền kề nhau.
- `uniq -c`: gộp các dòng liền kề giống nhau và in kèm số lần xuất hiện.
- `sort -r -n`: sắp xếp theo giá trị số (`-n`) ở đầu dòng theo thứ tự giảm dần (`-r`).
- `head -n 5`: chỉ giữ lại 5 dòng đầu tiên và bỏ phần còn lại.

Kết quả ví dụ:
```text
4189 /favicon.ico
3631 /2013/05/24/improving-security-of-ssh-private-keys.html
2124 /2012/12/05/schema-evolution-in-avro-protocol-buffers-thrift.html
1369 /
 915 /css/typography.css
```

Chuỗi công cụ `awk`, `sed`, `grep`, `sort`, `uniq`, `xargs` có thể xử lý **hàng gigabyte** log chỉ trong vài giây.

### So sánh: Chuỗi Unix Commands vs. Chương trình tự viết (Ruby)

Nếu viết bằng chương trình thông thường (ví dụ Ruby):
- Tạo hash table `counts = Hash.new(0)` trong bộ nhớ.
- Đọc từng dòng, tách trường thứ 7 (`line.split[6]` vì index từ 0), tăng `counts[url] += 1`.
- Sắp xếp hash table theo giá trị giảm dần và lấy 5 phần tử đầu.

Sự khác biệt cốt lõi không nằm ở cú pháp, mà ở **luồng thực thi (execution flow)** và **Sorting vs. In-memory Aggregation**:
- **In-memory hash table:** Tập làm việc (**working set** — lượng bộ nhớ cần truy cập ngẫu nhiên) phụ thuộc vào số lượng **URL phân biệt**. Nếu vừa trong RAM (ví dụ `1 GB`), cách này chạy rất nhanh ngay cả trên laptop.
- **Sorting (Unix `sort`):** Khi working set **lớn hơn RAM khả dụng**, phương pháp sắp xếp vượt trội vì tận dụng đĩa hiệu quả theo **sequential I/O**: chia nhỏ dữ liệu, sắp xếp từng chunk trong RAM, ghi ra đĩa thành các segment file rồi **merge sort** tuần tự — chính xác là nguyên lý của [[02 - SSTables and LSM-Trees]] trong Chương 3.
- Tiện ích `sort` của **GNU Coreutils** (Linux) tự động **spill to disk** khi dữ liệu vượt RAM và tự động **song song hóa trên nhiều nhân CPU**. Điểm nghẽn lúc này chỉ còn là tốc độ đọc file đầu vào từ đĩa.

---

## 3. Triết lý Unix (The Unix Philosophy)

Năm 1964, Doug McIlroy (cha đẻ của Unix pipes) ví von việc nối các chương trình giống như nối các đoạn **vòi tưới vườn (garden hose)**. Đến năm 1978, triết lý Unix được đúc kết thành 4 nguyên tắc:

1. **Make each program do one thing well:** Mỗi chương trình chỉ làm tốt một việc; khi có nhu cầu mới, viết công cụ mới thay vì nhồi nhét tính năng vào công cụ cũ.
2. **Expect the output of every program to become the input to another, as yet unknown, program:** Đầu ra phải gọn sạch, tránh thông tin thừa, tránh định dạng nhị phân hoặc cột cứng nhắc, không đòi hỏi tương tác người dùng.
3. **Design and build software to be tried early:** Thiết kế để thử nghiệm sớm (trong vài tuần), sẵn sàng vứt bỏ phần vụng về và viết lại.
4. **Use tools in preference to unskilled help:** Dùng công cụ tự động hóa tác vụ lập trình, kể cả phải viết công cụ tạm rồi bỏ.

> [!note] Ý nghĩa của `sort` trong hệ sinh thái Unix
> `sort` là một thuật toán sắp xếp tốt hơn hầu hết thư viện chuẩn của các ngôn ngữ lập trình (vốn không tự spill ra đĩa và không tự chạy đa luồng). Tuy vậy, đứng một mình `sort` hầu như vô dụng; nó chỉ trở nên mạnh mẽ khi kết hợp với `uniq`, `awk`, `head`.

### A Uniform Interface (Giao diện đồng nhất)
- Để đầu ra của bất kỳ chương trình nào nối được vào đầu vào của chương trình khác, mọi chương trình phải dùng chung một **giao diện I/O**. Trong Unix, đó là **file (file descriptor)** — một chuỗi byte có thứ tự (ordered sequence of bytes).
- Nhờ sự đơn giản này, cùng một khái niệm "file" đại diện được cho file trên đĩa, pipe/IPC (`stdin`, `stdout`, Unix socket), device driver (`/dev/audio`, `/dev/lp0`), hay TCP socket (tương tự cách URL + HTTP tạo nên web liên kết liền mạch thay cho các hệ thống BBS rời rạc trước kia).
- Theo quy ước, đa số công cụ Unix coi chuỗi byte là **văn bản ASCII**, mỗi bản ghi phân cách bởi ký tự xuống dòng `\n` (`0x0A`) (dù ký tự `0x1E` ASCII record separator vốn được sinh ra cho mục đích này).
- **Hạn chế:** Cách tách trường (whitespace, tab, CSV, pipe-separated) thiếu chặt chẽ; lệnh `{print $7}` kém trực quan hơn `{print $request_url}`. Dẫu vậy, nhiều hệ thống hiện đại thậm chí có cùng mô hình dữ liệu vẫn không xuất/nhập trơn tru được với nhau, gây ra tình trạng **Balkanization of data** (phân mảnh dữ liệu thành các ốc đảo).

### Separation of Logic and Wiring (Tách biệt logic và đấu nối I/O)
- Chương trình Unix chuẩn đọc từ `stdin` và ghi ra `stdout`, không cần quan tâm dữ liệu đến từ bàn phím, file hay tiến trình khác qua pipe (vốn dùng buffer nhỏ trong RAM, không ghi toàn bộ luồng trung gian xuống đĩa).
- Đây là một dạng **loose coupling**, **late binding**, hay **inversion of control**: người dùng shell tự do đấu nối đầu vào/đầu ra mà không sửa code chương trình; lập trình viên có thể viết thêm bộ lọc (ví dụ dịch `user-agent` hoặc IP sang mã quốc gia) và cắm thẳng vào pipeline.
- **Giới hạn của `stdin`/`stdout`:** Khó xử lý khi cần nhiều đầu vào hoặc nhiều đầu ra; không thể pipe trực tiếp đầu ra vào một kết nối mạng (vì BSD sockets API tách khỏi mô hình file thuần túy, khác với hệ điều hành nghiên cứu Plan 9 và Inferno biểu diễn TCP connection như file trong `/net/tcp`, nên Unix phải dùng thêm công cụ trung gian như `netcat` hoặc `curl`).

### Transparency and Experimentation (Tính minh bạch và dễ thử nghiệm)
- **Đầu vào bất biến (immutable):** Chạy đi chạy lại pipeline với các tham số khác nhau mà không làm hỏng dữ liệu gốc.
- **Dễ quan sát & gỡ lỗi:** Có thể ngắt pipeline ở bất kỳ bước nào và pipe vào `less` để kiểm tra định dạng trung gian.
- **Dễ khởi động lại từ giữa:** Ghi đầu ra của một công đoạn ra file tạm và dùng nó làm đầu vào cho công đoạn sau mà không cần chạy lại từ đầu.

> [!warning] Giới hạn lớn nhất của Unix Tools
> Dù cực kỳ linh hoạt và minh bạch, các công cụ Unix truyền thống **chỉ chạy được trên một máy đơn lẻ**. Khi dữ liệu vượt quá sức chứa và năng lực tính toán của một máy, ta cần các hệ thống phân tán như **Hadoop / MapReduce**.
