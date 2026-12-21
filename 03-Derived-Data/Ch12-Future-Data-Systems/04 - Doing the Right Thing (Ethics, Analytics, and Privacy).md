---
tags:
  - ddia
  - derived-data
  - ethics
  - predictive-analytics
  - privacy
  - surveillance
part: "Part III - Derived Data"
chapter: "Ch12"
status: complete
---

# 04 - Doing the Right Thing (Ethics, Analytics, and Privacy)

Mọi hệ thống đều được xây dựng vì một mục đích nào đó, nhưng mọi hành động đều kéo theo **hệ quả dự kiến lẫn hệ quả ngoài ý muốn (intended and unintended consequences)**. Khi nói về "dữ liệu" một cách trừu tượng, ta dễ quên rằng rất nhiều tập dữ liệu chính là **con người**: hành vi, sở thích, danh tính của họ. Công nghệ tự thân không tốt hay xấu (giống như một cỗ máy tìm kiếm hay một khẩu súng), điều quyết định là cách nó được sử dụng và tác động lên nhân phẩm con người. Kỹ sư phần mềm không thể chỉ tập trung vào kỹ thuật mà phủi bỏ trách nhiệm đạo đức (dù đã có bộ quy tắc như *ACM Software Engineering Code of Ethics and Professional Practice*, chúng hiếm khi được thảo luận và áp dụng thực tế).

---

## 1. Predictive Analytics (Phân tích dự đoán)

Dùng dữ liệu dự đoán thời tiết hay dịch bệnh là một chuyện; dùng thuật toán dự đoán khả năng tái phạm tội của tù nhân, khả năng vỡ nợ của người vay tiền, hay chi phí bảo hiểm y tế của một cá nhân lại tác động trực tiếp đến cuộc đời con người.

- **Nhà tù thuật toán ("Algorithmic prison"):** Từ góc nhìn doanh nghiệp, chi phí bỏ lỡ một cơ hội nhỏ thấp hơn nhiều so với chi phí một khoản nợ xấu hay nhân viên tồi — nên khi nghi ngờ, thuật toán sẽ chọn nói **"Không"**. Nếu một người (dù đúng hay oan) bị gắn nhãn "rủi ro", họ có thể bị loại khỏi thị trường lao động, hàng không, bảo hiểm, thuê nhà, tài chính một cách có hệ thống mà **không cần bằng chứng phạm tội và gần như không có cơ hội kháng cáo** (trái ngược nguyên tắc suy đoán vô tội).

### Bias and discrimination (Thiên kiến và phân biệt đối xử)
- Hệ thống Machine Learning không chỉ tự động hóa quy tắc do người viết mà còn **tự suy luận quy tắc từ dữ liệu** một cách mờ đục (opaque). Nếu dữ liệu đầu vào từ quá khứ có thiên kiến hệ thống, thuật toán sẽ **học và khuếch đại** thiên kiến đó ở đầu ra.
- Luật chống phân biệt đối xử cấm dùng các đặc trưng nhạy cảm (chủng tộc, tuổi tác, giới tính, khuyết tật, tôn giáo). Nhưng các đặc trưng thay thế (proxies) như **mã bưu điện (postal code)** hoặc **địa chỉ IP** tại các khu dân cư phân tách chủng tộc lại tương quan cực mạnh với chủng tộc. Tin rằng thuật toán nhận đầu vào thiên kiến có thể cho ra đầu ra công bằng bị châm biếm là **"machine learning is like money laundering for bias"** (rửa tiền cho thiên kiến).
- Phân tích dự đoán chỉ ngoại suy từ quá khứ; muốn tương lai tốt hơn quá khứ đòi hỏi **trí tưởng tượng đạo đức (moral imagination)** — thứ chỉ con người mới có.

### Responsibility and accountability (Trách nhiệm giải trình)
- Nếu con người sai, họ chịu trách nhiệm và nạn nhân có thể khiếu nại. Khi xe tự lái gây tai nạn hoặc thuật toán chấm điểm tín dụng phân biệt đối xử, **ai chịu trách nhiệm?**
- Điểm tín dụng truyền thống tóm tắt *"Bạn đã hành xử thế nào trong quá khứ?"* (và dù khó, vẫn có thể sửa sai nếu hồ sơ nhầm). Ngược lại, predictive analytics hoạt động theo kiểu *"Ai giống bạn, và những người giống bạn đã hành xử thế nào?"* — tức là **rập khuôn (stereotyping)** theo nhóm.
- **Bản chất xác suất vs. Cá nhân:** Ngay cả khi phân phối xác suất tổng thể đúng (ví dụ: tuổi thọ trung bình là 80), điều đó không có nghĩa một cá nhân cụ thể sẽ qua đời đúng sinh nhật lần thứ 80. Kết quả dự đoán mang tính xác suất và hoàn toàn có thể **sai ở từng trường hợp cá nhân**, khiến người bị xếp nhầm nhóm không có đường kêu cứu. Nguy hiểm hơn, dữ liệu còn bị các doanh nghiệp săn mồi lợi dụng để nhắm vào người yếu thế nhằm bán các khoản vay lãi suất cắt cổ hoặc bằng cấp vô giá trị.

### Feedback loops (Vòng lặp phản hồi tự củng cố)
- Ở mức nhẹ hơn, thuật toán gợi ý nội dung tạo ra **echo chambers (buồng vang thông tin)**, chỉ cho người dùng thấy quan điểm họ vốn đồng tình, nuôi dưỡng tin giả và phân cực xã hội (như tác động lên các cuộc bầu cử).
- Ở mức nghiêm trọng hơn, **vòng lặp phản hồi tự củng cố (self-reinforcing feedback loops)** đẩy con người vào vòng xoáy đi xuống: một người lao động giỏi gặp biến cố tài chính $\rightarrow$ trễ hạn hóa đơn $\rightarrow$ điểm tín dụng tụt $\rightarrow$ nhà tuyển dụng dùng điểm tín dụng để lọc hồ sơ nên họ mất cơ hội việc làm $\rightarrow$ thất nghiệp khiến nghèo hơn $\rightarrow$ điểm tín dụng càng tụt sâu hơn.
- Cần áp dụng **tư duy hệ thống (systems thinking)** — xem xét cả phần mềm lẫn con người tương tác với nó — để nhận diện xem hệ thống đang thu hẹp hay đang khuếch đại bất công xã hội.

---

## 2. Privacy and Tracking (Quyền riêng tư và Theo dõi)

Khi hệ thống chỉ lưu dữ liệu người dùng chủ động nhập vào để phục vụ chính họ, người dùng là *khách hàng*. Nhưng khi hành vi người dùng bị ghi nhận như tác dụng phụ, đặc biệt ở các dịch vụ miễn phí sống bằng **quảng cáo**, thì **nhà quảng cáo mới là khách hàng thực sự**, còn lợi ích người dùng bị đẩy xuống hàng thứ hai.

### Surveillance (Giám sát diện rộng)
> [!warning] Thí nghiệm tư duy: Thay từ "Data" bằng "Surveillance"
> Hãy thử đọc câu: *"Trong tổ chức định hướng giám sát (surveillance-driven) của chúng tôi, chúng tôi thu thập các luồng giám sát thời gian thực và lưu trong kho giám sát (surveillance warehouse). Các nhà khoa học giám sát dùng phân tích nâng cao để rút trích tri thức mới."*
> Trong làn sóng **Internet of Things (IoT)**, mọi không gian sống đang lắp micro nối mạng (smartphone, smart TV, loa thông minh, máy theo dõi trẻ em, đồ chơi dùng cloud speech recognition) với lịch sử bảo mật rất tệ. Ngay cả chế độ toàn trị khắc nghiệt nhất trong lịch sử cũng chỉ dám mơ đặt micro trong từng phòng và bắt mọi người mang theo thiết bị định vị — nay chúng ta tự nguyện làm điều đó cho các tập đoàn.

- Lập luận *"Tôi không có gì để giấu"* chỉ đúng nếu bạn nằm trong nhóm đa số thuận theo cấu trúc quyền lực hiện tại, không phải nhóm thiểu số yếu thế.
- Ngay cả khi mục đích ban đầu có vẻ vô hại (gợi ý tốt hơn), giám sát đang lan sang định giá bảo hiểm xe (thiết bị theo dõi trên xe), bảo hiểm y tế (fitness tracker), hay thậm chí dùng cảm biến chuyển động của smartwatch để **suy đoán mật khẩu bạn đang gõ phím** với độ chính xác cao.

### Consent and freedom of choice (Sự đồng thuận và Tự do lựa chọn)
- Người dùng không thể đưa ra **sự đồng thuận có ý nghĩa (meaningful consent)** khi chính sách quyền riêng tư tối nghĩa và bản thân họ không thể hiểu hết dữ liệu mình (cùng dữ liệu từ bạn bè) sẽ bị gộp và suy luận ra những gì trong các tập dữ liệu dẫn xuất.
- Dữ liệu bị trích xuất theo quan hệ một chiều, bất đối xứng (nhà cung cấp áp đặt điều khoản, không có đàm phán).
- Lựa chọn *"không thích thì đừng dùng"* cũng **không hề tự do**: khi một dịch vụ (smartphone, Facebook, Google) có hiệu ứng mạng (network effects) mạnh đến mức trở thành **điều kiện bắt buộc để tham gia đời sống xã hội và cơ hội nghề nghiệp**, việc từ chối sử dụng chỉ khả thi với số ít người có đặc quyền, thời gian và kiến thức.

### Privacy and use of data (Bản chất của Quyền riêng tư)
- Quan niệm *"quyền riêng tư đã chết"* vì người dùng vẫn đăng ảnh đời tư lên mạng xã hội là **hiểu sai định nghĩa**. **Quyền riêng tư (Privacy)** không phải là giấu kín mọi thứ, mà là **quyền tự quyết (decision right)**: tự do chọn tiết lộ điều gì cho ai, công khai điều gì và giữ bí mật điều gì.
- Hạ tầng giám sát không xóa bỏ quyền riêng tư mà **chuyển giao quyền đó từ cá nhân sang tập đoàn**. Công ty giữ bí mật những gì họ suy luận được về bạn (tránh bị coi là "creepy") rồi bán quyền nhắm mục tiêu quảng cáo (ví dụ: nhắm vào nhóm người mắc một căn bệnh nhạy cảm). Ngay cả các nút cài đặt riêng tư (*privacy settings*) chỉ kiểm soát những gì *người dùng khác* thấy, còn bản thân nhà cung cấp dịch vụ vẫn toàn quyền khai thác nội bộ.
- Các mối quan hệ tin cậy truyền thống (bác sĩ–bệnh nhân, luật sư–thân chủ) bị ràng buộc chặt chẽ bởi luật pháp và đạo đức nghề nghiệp; việc chuyển giao quyền riêng tư quy mô lớn cho các tập đoàn internet là điều chưa từng có tiền lệ lịch sử.

### Data as assets and power (Dữ liệu là tài sản độc hại và Quyền lực)
- Dữ liệu hành vi không phải *"rác thải vô giá trị (data exhaust)"*; trong mô hình quảng cáo, nó là **tài sản cốt lõi** của công ty (được mua bán, tổng hợp bởi các **data brokers** hoạt động trong bóng tối, và định giá startup theo lượng "eyeballs").
- Vì có giá trị, nhiều thế lực muốn chiếm đoạt nó: tin tặc (rò rỉ dữ liệu), người nội bộ, ban lãnh đạo mới khi công ty phá sản/bán lại, hoặc chính phủ tương lai ép buộc giao nộp. Do đó, các nhà phê bình gọi dữ liệu cá nhân là **"toxic asset" (tài sản độc hại)** hoặc **"hazardous material" (vật liệu nguy hại)**: cài đặt sẵn hạ tầng thu thập dữ liệu diện rộng là thói quen công dân tồi có thể tiếp tay cho một nhà nước cảnh sát (police state) trong tương lai. *"Knowledge is power"* — giám sát người khác trong khi tránh bị giám sát là một trong những hình thức quyền lực lớn nhất.

### Remembering the Industrial Revolution & Legislation vs. Self-regulation
- **Bài học Cách mạng Công nghiệp:** Tiến bộ công nghệ mang lại tăng trưởng kinh tế vượt bậc nhưng cũng gây ô nhiễm không khí/nguồn nước khủng khiếp, nhà ở tồi tàn và lao động trẻ em trong hầm mỏ; phải mất rất lâu xã hội mới lập được quy chuẩn bảo vệ môi trường và người lao động. Trong kỷ nguyên thông tin, như Bruce Schneier nhận định: **"Data is the pollution problem of the information age, and protecting privacy is the environmental challenge."**
- **Giới hạn của luật pháp:** Quy định như *1995 European Data Protection Directive* yêu cầu dữ liệu chỉ thu thập cho mục đích cụ thể, tường minh và không dư thừa — đi ngược lại hoàn toàn triết lý Big Data là thu thập tối đa để khám phá mục đích chưa lường trước. Ngược lại, quy định quá chặt có thể cản trở ứng dụng hữu ích (như phân tích dữ liệu y tế cứu người).
- **Hướng đi cần thiết:** Cần một **sự chuyển dịch văn hóa (culture shift)** trong ngành công nghệ: ngừng coi người dùng là các con số metric cần tối ưu mà hãy tôn trọng nhân phẩm và quyền tự quyết của họ (coi quyền riêng tư như tài nguyên công viên quốc gia — nếu không chủ động bảo vệ sẽ rơi vào *bi kịch của tài sản chung / tragedy of the commons*). Về mặt kỹ thuật, cần **xóa bỏ dữ liệu ngay khi không còn cần thiết (purge data)** (giải quyết mâu thuẫn với tính bất biến của event log) và **thực thi kiểm soát truy cập bằng giao thức mật mã (cryptographic protocols)** thay vì chỉ dựa vào lời hứa chính sách.
