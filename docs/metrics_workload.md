# Mô tả Metrics và Workload

> Tài liệu này phục vụ 2 mục trong đề:
> - **Phase 1** – "Performance metrics" (bước 3 trong quy trình 10 bước).
> - **Phase 2** – "A description of the workload" (bước 4, 7).
>
> Mọi nhận xét về code bên dưới tụi mình đều đã đọc source và chạy thử để kiểm tra lại (Python 3.12, commit `e8a70f8`).

---

## 1. Tụi mình đang đánh giá cái gì?

Đề yêu cầu cài các mô hình hàng đợi **M/M/1, M/M/1/K, M/M/∞, M/M/n/n, M/M/c, M/M/c/K** (và mạng hàng đợi) trên framework BKsyspeEvsim, rồi đánh giá hiệu năng của chúng. Ngoài ra phải ánh xạ bài toán **giao tiếp bất đồng bộ, non-blocking** sang tham số hàng đợi.

Cách ánh xạ tụi mình dùng (dựa theo `scenarios/coroutine_network_sim.py` và Figure 2 trong đề):

| Thế giới thật (async message) | Hàng đợi | Trong code |
|---|---|---|
| Message/request tới socket | Khách đến (arrival) | `Event` có `event_type="ARRIVAL"` |
| Khoảng cách giữa 2 message | Interarrival time, trung bình `1/λ` | `mean_interarrivaltime` |
| Thời gian handler xử lý 1 message | Service time, trung bình `1/μ` | `mean_servicetime` |
| Số worker/coroutine xử lý song song | Số server `c` | `maxServer` |
| Kích thước buffer của socket | Sức chứa `K` | giống `max_buffer_size` của `SocketState` |
| Message bị bỏ khi buffer đầy | Khách bị từ chối (blocking) | giống `stats["dropped"]` |
| Độ trễ mạng giữa 2 LP | Lookahead | `lookahead` của LP |

Như vậy có **2 thứ** có thể đo:
1. **Hệ thống được mô phỏng** (hàng đợi): chờ bao lâu, server bận bao nhiêu %, mất bao nhiêu message… Đây là phần chính của BTL.
2. **Bản thân simulator**: chạy nhanh hay chậm, xử lý được bao nhiêu event/giây. Phần này dùng để so cấu hình (dispatcher, `bucket_width`) và để biết chạy thí nghiệm tốn bao lâu.

---

## 2. Framework hiện tại đo được gì? (đã check code)

Đọc hết code thì thấy framework **chỉ có sẵn số đo phía simulator**. Mọi metric của hàng đợi đều phải tự code.

| Số đo | Có ở đâu | Ý nghĩa thật sự | Ghi chú |
|---|---|---|---|
| `events_processed` | [sequential_eventdispatcher.py:140](../bkitevsim/dispatchers/sequential_eventdispatcher.py#L140), [logical_coProcess.py:367](../bkitevsim/core/logical_coProcess.py#L367) | Số event đã giao cho LP xử lý | Ở dispatcher sync chỉ tăng khi `handle_event` chạy xong. Ở coroutine loop thì tăng cả khi không tìm thấy LP nhận. |
| `wall_time` | [sequential_eventdispatcher.py:150](../bkitevsim/dispatchers/sequential_eventdispatcher.py#L150), [logical_coProcess.py:476](../bkitevsim/core/logical_coProcess.py#L476) | Thời gian chạy thật (giây), đo bằng `time.perf_counter()` | Đây là thời gian thực, **không phải** thời gian mô phỏng. |
| `start_time`, `end_time` (trong `stats`) | [sequential_eventdispatcher.py:109](../bkitevsim/dispatchers/sequential_eventdispatcher.py#L109) | Giá trị `perf_counter()` lúc bắt đầu/kết thúc | Tên dễ nhầm với `end_time` của simulation. Đừng dùng làm sim time. |
| `coroutines_scheduled`, `context_switches` | [logical_coProcess.py:110-111](../bkitevsim/core/logical_coProcess.py#L110-L111) | — | **Luôn bằng 0.** `context_switches` không được tăng ở đâu cả. `coroutines_scheduled` chỉ tăng trong `_run_ready_coroutines()`, mà hàm này không được gọi. Chạy thử log ra `Switches: 0`. **Không dùng được.** |
| Thời điểm mô phỏng lúc dừng | `dispatcher.current_time` | Timestamp của event cuối được xử lý | Không nằm trong `stats`, phải tự đọc attribute. |
| Thống kê theo LP | `Simulation.get_statistics()` → `lp_statistics` ([simulation.py:269](../bkitevsim/core/simulation.py#L269)) | Gọi `get_statistics()` của từng LP nếu có | Mỗi app tự định nghĩa. Ví dụ các sample đếm `compute_count`, `messages_sent`, `messages_received`. Scenario network đếm `received/delivered/dropped/pushed/processed`. |

**Kết luận:** muốn có W, L, ρ… thì phải tự gắn bộ đếm vào state của LP và trả ra qua `get_statistics()`. Cách làm này giống pattern các sample đang dùng (xem mục 3.3).

---

## 3. Metrics

### 3.1 Metric của hệ thống hàng đợi

Gọi `T` là thời gian quan sát (sim time, sau khi bỏ warm-up), `N(t)` là số khách trong hệ thống tại thời điểm `t`.

| Ký hiệu | Tên | Cách tính từ mô phỏng | Áp dụng cho |
|---|---|---|---|
| **W** | Thời gian lưu lại hệ thống (response time) | Trung bình của `t_rời − t_đến` trên các khách đã rời | Tất cả |
| **Wq** | Thời gian chờ trong hàng | Trung bình của `t_bắt_đầu_phục_vụ − t_đến` | Tất cả (M/M/∞ và M/M/n/n thì Wq = 0, dùng để kiểm tra) |
| **L** | Số khách trung bình trong hệ thống | `(1/T)·∫N(t)dt`, tính theo diện tích, **không** lấy trung bình mẫu | Tất cả |
| **Lq** | Số khách trung bình đang chờ | Như L nhưng chỉ đếm khách trong hàng | Tất cả |
| **U** (ρ) | Hiệu suất server | `tổng thời gian bận / (c·T)` | Tất cả, riêng M/M/∞ thì đo số server bận trung bình |
| **X** | Throughput | `số khách rời / T` | Tất cả |
| **P_block** | Xác suất bị từ chối | `số khách bị drop / số khách đến` | M/M/1/K, M/M/n/n, M/M/c/K |
| **P_wait** | Xác suất phải chờ | `số khách phải xếp hàng / số khách được nhận` | M/M/c, M/M/c/K |
| W_p95, L_max | Phân vị 95% của W, hàng dài nhất | Lưu danh sách W rồi lấy percentile | Tùy chọn, để xem đuôi phân phối |

Trong ngữ cảnh async, W chính là **độ trễ end-to-end của một message**, P_block là **tỉ lệ mất message**, còn U cho biết **worker có bị quá tải không**.

**Công thức lý thuyết để validate** (đặt `a = λ/μ`, `ρ = λ/(cμ)`):

| Mô hình | Công thức chính |
|---|---|
| M/M/1 | `L = ρ/(1−ρ)`, `W = 1/(μ−λ)`, `Wq = ρ/(μ−λ)`, cần ρ < 1 |
| M/M/1/K | `P_K = (1−ρ)ρ^K / (1−ρ^(K+1))` (ρ ≠ 1), `λ_eff = λ(1−P_K)` |
| M/M/∞ | `L = a`, `W = 1/μ`, `Wq = 0` |
| M/M/n/n | `P_block = B(n,a)` (Erlang B), tính đệ quy `B(0)=1`, `B(k) = a·B(k−1) / (k + a·B(k−1))` |
| M/M/c | `P_wait = C(c,a) = c·B / (c − a(1−B))` với `B = B(c,a)`; `Wq = C/(cμ − λ)` |
| M/M/c/K | `p0 = [Σ_{n=0}^{c−1} aⁿ/n! + (a^c/c!)·Σ_{n=c}^{K} ρ^(n−c)]⁻¹`, `P_K = a^K/(c!·c^(K−c))·p0` |

Ngoài ra còn kiểm tra nhanh bằng **định luật Little**: `L ≈ λ_eff·W` và `Lq ≈ λ_eff·Wq`. Định luật này đúng cho mọi mô hình nên rất tiện để verify code.

### 3.2 Metric của simulator

| Metric | Cách tính | Dùng để làm gì |
|---|---|---|
| `events_processed` | Có sẵn | Kiểm tra nhanh, ví dụ M/M/1 chạy đủ lâu thì ≈ 2 × số khách (ARRIVAL + DEPARTURE) |
| `wall_time` | Có sẵn | Thời gian chạy một lần |
| Event rate | `events_processed / wall_time` | So tốc độ giữa các dispatcher và các giá trị `bucket_width` |
| Tỉ lệ sim/real | `T / wall_time` | Ước lượng chạy hết bộ thí nghiệm tốn bao lâu |

### 3.3 Đo trong code như thế nào

Không cần sửa framework. Chỉ cần làm ba việc trong LP của mình:

1. **Mang thời điểm đến theo khách**: bỏ `arrival_time` vào `payload` của event, hoặc lưu trong hàng đợi của LP. Lúc khách rời thì `W = now − arrival_time`.
2. **Tích diện tích cho L và U**: mỗi lần `handle_event`, trước khi đổi state thì cộng `N·(now − t_last)` vào `area_n`, cộng `(now − t_last)` vào `busy_time` nếu đang bận.
3. **Chốt ở `finalize()`**: dispatcher gọi `finalize()` cho mọi LP khi kết thúc ([sequential_eventdispatcher.py:146-147](../bkitevsim/dispatchers/sequential_eventdispatcher.py#L146-L147)). Ở đây cộng nốt đoạn diện tích từ event cuối tới `end_time`.

Đoạn code rút gọn (dùng LP sync + `SequentialEventDispatcher`):

```python
def _accumulate(self, now):
    s = self.state
    dt = now - s.t_last
    s.area_n += self._n() * dt          # ∫N(t)dt
    if s.busy:
        s.busy_time += dt
    s.t_last = now

def handle_event(self, ev):
    now = ev.timestamp
    self._accumulate(now)               # luôn tích diện tích TRƯỚC khi đổi state
    if ev.event_type == "ARRIVAL":
        self.send_event(Event(now + self.rng.expovariate(self.lam), self.lp_id, self.lp_id, "ARRIVAL"))
        ...                             # rảnh thì phục vụ luôn, bận thì vào hàng / drop nếu đầy
    else:  # DEPARTURE
        self.state.sum_w += now - ev.payload["arrival"]
        ...

def finalize(self):
    self._accumulate(self.end_time)
```

**Chạy thử** một prototype M/M/1 viết theo cách trên, với λ = 0.8, μ = 1, T = 20 000, 1 replication, seed = 1:

| | W | Wq | L | U | X |
|---|---|---|---|---|---|
| Lý thuyết | 5.000 | 4.000 | 4.000 | 0.800 | 0.800 |
| Mô phỏng, `bucket_width = 32` | 4.834 | 3.828 | 3.854 | 0.802 | 0.797 |
| Mô phỏng, `bucket_width = 1.0` (mặc định) | **−157.5** | **−158.5** | **−68.6** | 0.819 | 0.737 |

Dòng thứ hai khớp lý thuyết, sai lệch nằm trong mức dao động của một lần chạy. Dòng thứ ba ra **W âm**, do lỗi của LadderQueue (giải thích ở mục 4.3). Đây là lý do `bucket_width` phải được xem là một tham số của workload.

### 3.4 Lưu ý khi đo

- **Warm-up:** hệ thống bắt đầu ở trạng thái rỗng, nên giai đoạn đầu không đại diện cho trạng thái ổn định. Bỏ khoảng 10% thời gian đầu, hoặc vẽ W theo thời gian rồi chọn điểm cắt. Muốn bỏ warm-up thì reset các bộ đếm khi `now` vượt `T_warmup`.
- **Replication:** mỗi cấu hình chạy ít nhất 5–10 lần với seed khác nhau. Báo cáo giá trị trung bình kèm khoảng tin cậy 95% (`mean ± t·s/√n`).
- **Khách còn lại lúc kết thúc** không được tính vào W/Wq vì chưa rời hệ thống. T đủ lớn thì ảnh hưởng không đáng kể.
- **ρ gần 1** (M/M/1 với ρ = 0.95) hội tụ rất chậm, nên cần T lớn hơn hẳn các mức tải khác.

---

## 4. Workload

### 4.1 Workload của các sample hiện có

Tụi mình chạy cả 3 sample (`python -m ...`) để xem thực tế chúng làm gì:

| Sample | Workload | Kết quả chạy |
|---|---|---|
| `apps/synchronous_sequential_app.py` | 4 LP nối vòng. Mỗi LP chạy `COMPUTE` (xử lý 0.05) rồi gửi `MESSAGE` cho LP kế tiếp và tự hẹn `COMPUTE` mới sau `lookahead = 0.1`. `max_computes = 5`, `end_time = 0.3`. | 12 event, **dừng ở t = 0.15**. Theo thiết kế phải chạy tới 0.3, nhưng `0.15 + 0.05 + 0.1 = 0.30000000000000004 > 0.3` do lỗi số thực, nên event ở "0.3" bị cắt. |
| `apps/distributed_sequential_app.py` | Giống trên, nhưng LP là coroutine và nhận `MESSAGE` thì hẹn thêm `MSG_PROCESSED` sau 0.02. `end_time = 0.4`. | 24 event. App ghi `dispatcher="distributed_sequential"`, nhưng vì LP là `BkSysCoLogicalProcess` nên `Simulation` **tự chuyển sang `BkSysCoEventLoop`** ([simulation.py:175](../bkitevsim/core/simulation.py#L175)). `DistributedEventDispatcher` thực ra không được dùng. |
| `scenarios/coroutine_network_sim.py` | 5 request HTTP đến ở thời điểm **cố định** 0.05, 0.12, 0.20, 0.30, 0.40. Socket đẩy sang App sau 0.001, App gửi ACK lại sau 0.001. | 15 event (5 NETWORK_DATA + 5 APP_DATA + 5 APP_ACK), `dropped = 0`. |

Nhận xét:
- Cả 3 workload đều **tất định** (không có ngẫu nhiên) và rất nhỏ, chỉ để demo API.
- Trong scenario network, socket nhận xong là `pop` khỏi buffer ngay ([coroutine_network_sim.py:157](../scenarios/coroutine_network_sim.py#L157)), còn App xử lý gần như tức thì. Vì vậy **không bao giờ có hàng đợi thật** và `max_buffer_size = 10` không bao giờ bị chạm tới. Muốn dùng scenario này làm M/M/1/K thì phải thêm thời gian phục vụ ngẫu nhiên và chỉ lấy message khỏi buffer khi App xử lý xong.

→ Các sample **không dùng được làm workload đánh giá hiệu năng**. Tụi mình cần workload ngẫu nhiên như mục 4.2.

### 4.2 Workload đề xuất

**Mô hình tải:**
- Arrival: quá trình Poisson với tốc độ λ, tức interarrival ~ Exponential(λ), sinh bằng `random.Random(seed).expovariate(λ)`.
- Service: Exponential(μ). Tụi mình **cố định μ = 1** (thời gian phục vụ trung bình 1 đơn vị) và thay đổi λ để đổi mức tải. Như vậy kết quả đọc thẳng ra theo "đơn vị thời gian phục vụ".
- Mỗi LP dùng một `random.Random(seed)` riêng để chạy lại ra đúng kết quả cũ.

**Tham số workload và tham số hệ thống:**

| Tham số | Loại | Giá trị dự kiến |
|---|---|---|
| λ (tốc độ đến) | workload | theo bảng bên dưới |
| μ (tốc độ phục vụ) | hệ thống | 1.0 |
| c (số server) | hệ thống | 1, 2, 4 (n = 1, 2, 5, 10 cho M/M/n/n) |
| K (sức chứa) | hệ thống | 5, 10, 20 |
| T (`end_time`) | thí nghiệm | 20 000 (với ρ = 0.95 thì 100 000) |
| T_warmup | thí nghiệm | 10% của T |
| Số replication | thí nghiệm | 10, seed 1..10 |
| `bucket_width` | simulator | ≥ T/1024, xem mục 4.3 (T = 20 000 thì chọn 32) |
| Dispatcher | simulator | `sequential` (LP sync) |

**Mức tải theo từng mô hình:**

| Mô hình | Thay đổi | Giá trị | Muốn thấy gì |
|---|---|---|---|
| M/M/1 | ρ = λ | 0.3, 0.5, 0.7, 0.8, 0.9, 0.95 | W tăng vọt khi ρ → 1 |
| M/M/1/K | K × ρ | K ∈ {5, 10, 20}, ρ ∈ {0.5, 0.9, 1.2} | P_block theo K. ρ > 1 vẫn ổn định vì hàng hữu hạn. |
| M/M/∞ | a = λ | 1, 5, 10 | L = a, Wq = 0 (kiểm tra tính đúng) |
| M/M/n/n | n × a | n ∈ {1, 2, 5, 10}, a ∈ {0.5n, 0.8n, 1.0n} | So P_block với Erlang B |
| M/M/c | c × ρ | c ∈ {1, 2, 4}, ρ ∈ {0.5, 0.8, 0.9} | Cùng ρ thì c lớn có Wq nhỏ hơn hay không |
| M/M/c/K | c × K | c = 2, K ∈ {4, 10}, ρ ∈ {0.8, 1.2} | Đánh đổi giữa W và P_block |
| Mạng hàng đợi | λ vào, μ từng node | Topology như Figure 1 của đề (I/O → CPU → Disk/Printer, có vòng lặp) | Tìm nút cổ chai (node có U cao nhất) |

Có thể gom lại thành 3 mức cho dễ trình bày: **nhẹ** (ρ ≈ 0.3–0.5), **trung bình** (ρ ≈ 0.7–0.8), **nặng** (ρ ≥ 0.9, hoặc > 1 với hàng hữu hạn).

### 4.3 Ràng buộc từ code khi chọn workload

Đây là những thứ tìm ra khi đọc và chạy code. Chọn workload mà không để ý là kết quả sai.

1. **`bucket_width` phải đủ lớn so với thời gian mô phỏng (quan trọng nhất).**
   LadderQueue chỉ có `num_buckets = 1024` bucket xoay vòng ([ladder_queue.py:72](../bkitevsim/queues/ladder_queue.py#L72): `int(timestamp / bucket_width) % num_buckets`). Khi `timestamp / bucket_width ≥ 1024`, event bị "quấn" về bucket nhỏ và **pop ra sai thứ tự**. Thử với `bucket_width = 1.0`: push các event t = 500, 1025, 3, 1023.9 thì pop ra theo thứ tự `1025, 3, 500, 1023.9`. Hậu quả là W âm như bảng ở mục 3.3.
   → Quy tắc: **`bucket_width > (timestamp lớn nhất có thể) / 1024`**, nên chừa dư vì event ARRIVAL kế tiếp có thể nằm sau `end_time`. `num_buckets` không chỉnh được qua `SimulationOptions`, chỉ chỉnh được `bucket_width`.
   Scenario network đang dùng `bucket_width = 0.001` nên chỉ an toàn tới t ≈ 1.024. Nếu tăng `end_time` của scenario này thì cũng dính lỗi.
2. **`end_time` bị so bằng số thực.** Dispatcher dừng khi gặp event có `timestamp > end_time` ([sequential_eventdispatcher.py:121](../bkitevsim/dispatchers/sequential_eventdispatcher.py#L121)). Cộng dồn số thực có thể làm event "đúng biên" bị cắt, như ví dụ sample sync ở trên. Với workload ngẫu nhiên thì không sao, nhưng khi test tất định nên để `end_time` dư một chút.
3. **Không truyền được `end_time` vào model qua `create_lp`.** `Simulation.create_lp` tự bỏ các tham số tên `model`, `end_time`, `dispatcher` ([simulation.py:130-131](../bkitevsim/core/simulation.py#L130-L131)). Muốn LP biết T để chốt diện tích trong `finalize()` thì đặt tên khác (ví dụ `horizon`).
4. **Có LP coroutine là dispatcher luôn thành `BkSysCoEventLoop`**, bất kể `SimulationOptions.dispatcher` ghi gì. Nếu muốn so `sequential` với `distributed_sequential` thì phải dùng LP sync.
5. **Event trùng timestamp được xử lý theo thứ tự push (FIFO)**, nhờ `_entry_count` trong LadderQueue ([ladder_queue.py:100](../bkitevsim/queues/ladder_queue.py#L100)), đã chạy thử để xác nhận. Điều này hợp với kỷ luật FCFS.
6. **Framework không chặn event "về quá khứ".** Dispatcher không kiểm tra `timestamp ≥ current_time`, nên LP phải tự đảm bảo mọi event mới có `timestamp ≥ now`.
7. **Không dùng tham số `timeout` của `wait_for`/`wait_for_event`.** Timeout tính theo **giây thật** chứ không phải sim time ([logical_coProcess.py:209](../bkitevsim/core/logical_coProcess.py#L209)). Hơn nữa khi hết hạn, code `raise EVENT_TIMEOUT_ERROR` ([logical_coProcess.py:219](../bkitevsim/core/logical_coProcess.py#L219)), mà tên này không được định nghĩa, nên sẽ văng `NameError`.

---

## 5. Tóm tắt

- Framework chỉ cho sẵn `events_processed` và `wall_time`. Hai số `coroutines_scheduled` và `context_switches` luôn bằng 0.
- Metric hàng đợi (W, Wq, L, Lq, U, X, P_block, P_wait) phải tự đo trong LP. Cách đo ở mục 3.3 đã được thử với M/M/1 và cho kết quả khớp lý thuyết.
- Workload chính là Poisson/Exponential với μ = 1, thay λ, c, K theo bảng ở mục 4.2. Mỗi cấu hình chạy 10 replication và bỏ 10% warm-up.
- **Nhớ đặt `bucket_width ≥ T/1024`**, nếu không LadderQueue trả event sai thứ tự và mọi metric đều sai.
