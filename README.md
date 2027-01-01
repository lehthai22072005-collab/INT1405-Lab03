# Lab 3 — Logical Clock Simulator

## Thông tin bài nộp

- Sinh viên: **Lê Hồng Thái**
- Mã sinh viên: **N23DCCN054**
- Email trường: **n23dccn054@student.ptithcm.edu.vn**
- Đơn vị: Khoa Công nghệ Thông tin 2, Học viện Công nghệ Bưu chính Viễn thông – Phân viện TP. Hồ Chí Minh
- Môn học: **INT1405 – Hệ thống Phân tán**

Đề: `Lect03_time_and_synchronization.pdf, trang/slide 52–54` trong Htpt.zip.

## Chạy

Từ thư mục chứa file chạy, dùng Python 3.10 trở lên. Trên Windows dùng `py -m venv .venv` và thay `.venv/bin/python` bằng `.venv\Scripts\python.exe`.

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python app.py
```

Mở http://127.0.0.1:5103. Ctrl+C để dừng.

## Cách hoạt động và ví dụ

Ba worker thread P0, P1, P2 giữ Lamport và vector riêng trong hàm `run`. Controller giao lệnh bằng queue, mỗi worker có mailbox nhận thông điệp, kết quả đi qua output queue. Không có biến clock toàn cục được các worker sửa chung.

- Local/send: tăng Lamport và thành phần vector của chính mình.
- Receive: so sánh vector cũ với vector gửi đến **trước merge**, rồi `L=max(L_local,L_msg)+1`, lấy max từng thành phần vector và tăng thành phần của mình.
- Hai vector concurrent khi không vector nào nhỏ hơn hoặc bằng vector kia theo mọi thành phần.

```text
Controller → command queues → P0 / P1 / P2 → output queue → dashboard
                              ↕ mailbox queues ↕
```

Bấm **Gửi → nhận**: P0 local có L=1, V=[1,0,0]; P0 send có L=2, V=[2,0,0]; P1 nhận thành L=3, V=[2,1,0]. Bấm **Hai sự kiện đồng thời**: P0 và P2 local riêng, sau đó P0 gửi cho P2; P2 log `CONCURRENT DETECTED` trước merge. Đây là quan hệ sự kiện, không tự kết luận có xung đột dữ liệu.

Bấm **Chạy ngẫu nhiên** tạo 15 lệnh local/send/receive. Tự thao tác bằng Node và Đích gửi; nhận queue trống báo lỗi. Event A/B là số `E` hiển thị trên trace, dùng nút So sánh A/B. Reset đưa đồng hồ về 0.

## Cấu trúc

`app.py` phục vụ web và API Flask, `engine.py` chứa thuật toán của bài, `core.py` cung cấp tiện ích nền. Giao diện nằm trong `templates/` và `static/`. Có thể tải trace JSON trực tiếp từ trang web.

## Minh chứng

- [Ảnh chụp thực nghiệm](evidence/demo.png)
- [Trace đồng hồ](evidence/clock-trace.json)
