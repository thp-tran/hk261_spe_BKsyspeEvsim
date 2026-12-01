# Hướng dẫn sử dụng BkiTevSim

Chạy các lệnh từ thư mục gốc dự án bằng Python 3.10 trở lên. Không cần cài `uv`. Phần mô phỏng và kiểm thử dùng thư viện chuẩn Python; chỉ phần vẽ biểu đồ cần `matplotlib`.

## Chuẩn bị

```powershell
python --version
python -m venv .venv
.venv\Scripts\Activate.ps1
```

Môi trường ảo là tùy chọn. Trên macOS/Linux, kích hoạt bằng `source .venv/bin/activate`.

## Chạy mô phỏng đơn lẻ

```powershell
python -m scenarios.single_queue
python -m scenarios.course_registration_network
```

`single_queue` chạy sáu mô hình M/M riêng lẻ. Chọn một mô hình bằng `--model mm1`, `mm1k`, `mminf`, `mmnn`, `mmc` hoặc `mmck`. Tốc độ đến là `--lambda-rate`, tốc độ phục vụ là `--mu`, số máy phục vụ là `--c` hoặc `--n`, tổng sức chứa là `--K`.

`course_registration_network` chạy mạng sáu trạm. Các tham số chính: `--alpha` (tốc độ đến), `--mu` (tốc độ phục vụ), `--c` và `--K` (máy phục vụ và sức chứa ở S3), `--c2` (máy ở S2), `--p` (xác suất đi vào S3). Dùng `--json` để xuất dữ liệu JSON. Thêm `--help` vào từng lệnh để xem mọi tùy chọn.

Các mô phỏng quan sát trong khoảng `(warmup, duration]`, mặc định từ thời điểm 100 đến 1000. `seed` giúp tái lập kết quả. Thời gian là đơn vị thời gian mô phỏng.

## Nghiên cứu 24 cấu hình

Lệnh này chạy `c ∈ {1,2}`, `K ∈ {5,10,20}`, `p ∈ {0.5,0.7,0.8,0.9}` với 30 lượt đo cho mỗi cấu hình (và các lượt pilot chọn warm-up):

```powershell
python -m scenarios.course_registration_study
```

Khi chạy, terminal hiện tiến độ từng cấu hình. **Khi hoàn tất, lệnh in bảng tổng kết mô phỏng 24 dòng** với `c`, `K`, `p`, `E[r]`, `X`, `P_loss`. Bảng này chỉ chứa trung bình **simulation**, không có cột theory. Kết quả chi tiết được lưu tại `results/course_registration_study.json`; `configurations[i].runs` chứa từng lượt, còn `configurations[i].summary.network` chứa trung bình cho dòng thứ `i`.

Có thể tùy chỉnh `--duration`, `--pilot-replications`, `--replications`, `--seed`, `--jobs`, `--warmup-candidates`, `--warmup-tolerance` và `--output`. Chẳng hạn `--jobs 4` chạy tối đa bốn cấu hình song song. Tệp JSON được ghi dần; trường `complete` là `true` khi đủ 24 cấu hình.

### Các chỉ số

| Chỉ số | Ý nghĩa |
| --- | --- |
| `E[n]` | Số yêu cầu trung bình trong hệ thống. |
| `E[n_q]` | Số yêu cầu trung bình đang chờ. |
| `E[r]` | Thời gian phản hồi trung bình. |
| `E[w]` | Thời gian chờ trung bình. |
| `X` | Thông lượng, số yêu cầu hoàn tất trên một đơn vị thời gian. |
| `P_block` | Tỷ lệ bị chặn tại một trạm. |
| `P_loss` | Tỷ lệ bị loại trên toàn mạng. |
| `U` | Mức sử dụng máy phục vụ. |
| `E[n_s]` | Số yêu cầu trung bình đang được phục vụ. |

Giá trị `n/a` nghĩa là chỉ số không áp dụng hoặc không có đủ mẫu để tính.

### Vẽ biểu đồ từ JSON nghiên cứu

```powershell
python -m pip install matplotlib
python -m scenarios.course_registration_charts
```

Biểu đồ được lưu tại `results/course_registration_study.svg` sau khi nghiên cứu hoàn tất.

## Ví dụ framework và kiểm thử

```powershell
python -m scenarios.coroutine_network_sim
python -m apps.distributed_sequential_app
python -m apps.synchronous_sequential_app
python -m unittest discover -s tests -v
```

Chạy riêng ba test của `NetworkTests` cùng lúc hoặc từng test:

```powershell
python -m unittest tests.test_course_registration_network.NetworkTests -v
python -m unittest tests.test_course_registration_network.NetworkTests.test_network_conservation -v
python -m unittest tests.test_course_registration_network.NetworkTests.test_path_consistency -v
python -m unittest tests.test_course_registration_network.NetworkTests.test_littles_law -v
```

## Lỗi thường gặp

- `No module named scenarios`: mở terminal tại thư mục gốc dự án rồi chạy bằng `python -m ...`.
- `No module named matplotlib`: cài bằng `python -m pip install matplotlib` trong đúng môi trường Python.
- Không vẽ được biểu đồ do tệp nghiên cứu chưa hoàn chỉnh: chờ lệnh study chạy hết 24 cấu hình.
