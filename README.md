# Chương 07 · Nhất quán phiên qua proxy

**INT1405 · Điểm danh** · [Mã nguồn](code/) · [Hướng dẫn](code/README.md) · [Tài liệu thiết kế](Bao_cao_lab_7.pdf)

| Thông tin | Nội dung |
| --- | --- |
| Trường | Học viện Công nghệ Bưu chính Viễn thông - Phân viện Thành phố Hồ Chí Minh |
| Khoa | Công nghệ Thông tin 2 |
| Học phần | INT1405 Hệ thống Phân tán |
| Sinh viên | Lê Tiến Hưng |
| Mã sinh viên | N23DCCN023 |
| Email trường | [n23dccn023@student.ptithcm.edu.vn](mailto:n23dccn023@student.ptithcm.edu.vn) |

## Yêu cầu bài tập

Xây dựng ba bản sao và proxy theo dõi vector đọc, ghi của từng phiên. Khi đổi bản sao, bảo đảm đọc thấy dữ liệu vừa ghi (Read Your Writes) và không đọc lùi phiên bản (Monotonic Reads). Trì hoãn phản hồi khi bản sao thiếu cập nhật và lấy phần còn thiếu.

## Dữ liệu và kịch bản mẫu

Ghi profile Alice tại S1. Trì hoãn truyền sang S2 và S3 tới nhịp 5, rồi chuyển nơi đọc trước khi bản sao kịp đồng bộ.

## Cài đặt và chạy

Python 3.10 trở lên với thư viện chuẩn. Tải hoặc clone kho mã nguồn. Mở PowerShell tại thư mục gốc của repo và chạy các lệnh sau.

```powershell
cd code
python session_proxy.py
```

## Kết quả thực thi

Proxy phát hiện vector thiếu, tạm dừng và lấy bản ghi S1:1. Nhật ký xác nhận RYW, MR và sự hội tụ của ba bản sao.

![Kết quả chạy chương 07](minh_chung/ket-qua.png)

[Xem toàn bộ đầu ra của chương trình](minh_chung/ket-qua.txt)

## Đối chiếu tiêu chí và minh chứng

Proxy giữ V_read và V_write theo phiên. Nếu đồng hồ của bản sao đích thiếu cập nhật, proxy tạm chặn yêu cầu, lấy tập ghi còn thiếu rồi mới trả dữ liệu. Tìm STALL, RESUME, PASS RYW và PASS MR trong nhật ký để theo dõi hai lần chuyển bản sao.

## Kiểm thử tự động

Sau khi cài đặt, chạy trong thư mục `code` của chương. Bộ [kiểm thử](code/test_session_proxy.py) gồm 10 trường hợp. Kết quả mong đợi là `OK`.

```powershell
python -m unittest -v
```
