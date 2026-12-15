# Quy định commit và triển khai

Áp dụng cho cả 4 thành viên từ 02/12/2026 đến ngày nộp 16/12/2026. Kế hoạch chung: [tasks/TASKS.md](tasks/TASKS.md). Cách chạy hệ thống: [HOW_TO_RUN.md](HOW_TO_RUN.md).

## Tóm tắt 7 quy tắc

1. **Không push thẳng vào `main`.** Mọi thay đổi đi qua Pull Request (PR), có ít nhất 1 người duyệt.
2. **Mỗi task một nhánh ngắn**, sống không quá 2 ngày. Tên nhánh có mã task: `feat/A2-doc-kafka`.
3. **Commit theo mẫu** `loại(phạm vi): mô tả`, ví dụ `feat(producer): gửi từng dòng CSV vào Kafka`.
4. **Trước khi mở PR**: `make lint` và `make test` phải qua. Sửa hạ tầng thì thêm `make smoke`.
5. **Đổi hợp đồng dữ liệu** (`schemas.py`, `DATA_CONTRACT.md`) thì A phải duyệt, sửa cả code lẫn tài liệu trong cùng PR.
6. **Không commit** `.env`, CSV thật (trừ `data/User0_credit_card_transactions.csv` của đề bài), checkpoint, log, file tạm.
7. **Sau mỗi lần merge**, mọi người `git pull` rồi `docker compose up -d --build` để máy mình giống `main`.

---

## 1. Nhánh

```mermaid
gitGraph
    commit id: "khung dự án"
    branch feat/A2-doc-kafka
    commit id: "đọc Kafka"
    checkout main
    branch feat/B2-producer
    commit id: "producer"
    checkout main
    merge feat/A2-doc-kafka id: "PR #3"
    merge feat/B2-producer id: "PR #4" tag: "m1"
```

| Nhánh | Mục đích | Ai được ghi |
|---|---|---|
| `main` | Luôn chạy được: `make up` + `make smoke` qua | Chỉ qua PR (squash merge) |
| `<loại>/<mã task>-<mô tả>` | Làm 1 task | Người làm task |

Tên nhánh viết thường, không dấu, nối bằng gạch ngang:

| Ví dụ | Khi nào |
|---|---|
| `feat/A3-phan-loai-su-kien` | Thêm tính năng của task A3 |
| `fix/B3-parse-xml-vcb` | Sửa lỗi trong phần của task B3 |
| `docs/M0-data-contract` | Chỉ sửa tài liệu |
| `infra/D1-hosts-datanode` | Sửa `docker/`, `compose.yaml`, `Makefile` |
| `test/B8-chuan-hoa` | Chỉ thêm test |

Nhánh theo người ghi ở đầu các file task (`feat/streaming`, `feat/producer-fx`, `feat/powerbi`, `feat/airflow-export`) chỉ là **tiền tố gợi ý theo khối**. Không giữ một nhánh dài cho cả 2 tuần: nhánh càng sống lâu càng khó merge.

### Làm một task từ đầu đến cuối

```bash
git switch main && git pull                      # 1. Lấy main mới nhất
git switch -c feat/A2-doc-kafka                  # 2. Tạo nhánh cho task

# ... sửa code, chạy thử ...
git add src/streaming/job.py                     # 3. Chỉ add file liên quan, tránh `git add .`
git commit -m "feat(streaming): đọc Kafka và in sự kiện ra console"

git fetch origin && git rebase origin/main       # 4. Cập nhật theo main trước khi mở PR
make lint && make test                           # 5. Kiểm tra
git push -u origin feat/A2-doc-kafka             # 6. Đẩy lên, mở PR trên GitHub
```

Sau khi PR được merge: `git switch main && git pull && git branch -d feat/A2-doc-kafka`.

Đã push mà cần rebase lại thì dùng `git push --force-with-lease`, **chỉ trên nhánh của mình**. Không bao giờ force-push `main`.

## 2. Commit

### Mẫu

```text
<loại>(<phạm vi>): <mô tả ngắn, tối đa 72 ký tự, không chấm cuối>

<thân (tùy chọn): vì sao đổi, ảnh hưởng gì>

Refs: A3
```

| Loại | Dùng khi |
|---|---|
| `feat` | Thêm chức năng |
| `fix` | Sửa lỗi |
| `docs` | Chỉ sửa tài liệu |
| `test` | Thêm hoặc sửa test |
| `refactor` | Đổi cấu trúc code, không đổi hành vi |
| `infra` | Docker, compose, Makefile, script khởi tạo |
| `chore` | Việc lặt vặt: `.gitignore`, phụ thuộc, định dạng |

| Phạm vi | Thư mục |
|---|---|
| `producer` | `src/producer/` |
| `fx` | `src/exchange_rate/` |
| `streaming` | `src/streaming/` |
| `export` | `src/export/` |
| `dags` | `dags/` |
| `schemas` | `src/common/` |
| `docker` | `docker/`, `compose.yaml` |
| `powerbi` | `powerbi/` |
| `analysis` | `docs/analysis.md` |
| `tasks` | `docs/tasks/` |

Ví dụ tốt:

```text
feat(fx): lấy tỷ giá USD mua chuyển khoản từ XML Vietcombank
fix(streaming): đọc lại fx_rates trong mỗi micro-batch
docs(schemas): chốt PUBLISHED_COLUMNS ở M0
infra(docker): giảm spark.cores.max xuống 2
test(producer): chuẩn hóa ngày, giờ, tiền, zip, is_fraud
```

Tránh: `update`, `fix bug`, `sửa`, `wip`, `final`, `final2`.

### Một commit làm một việc

- Mỗi commit chạy được, không để `main` hỏng giữa chừng.
- Không trộn sửa định dạng hàng loạt với sửa logic trong cùng commit.
- Đổi tên hoặc chuyển file: commit riêng, để Git nhận ra đó là đổi tên.

### Không được commit

| Thứ | Lý do | Đã chặn trong `.gitignore`? |
|---|---|---|
| `.env` | Cấu hình riêng từng máy | Có |
| CSV dữ liệu thật khác (`data/*.csv`, `data/raw/`) | Nặng, không phải mã nguồn | Có |
| Checkpoint, log, `volumes/` | Sinh ra khi chạy | Có |
| `.venv/`, `__pycache__/`, `.ruff_cache/` | Sinh ra khi cài | Có |
| File khóa Power BI `~$*.pbix` | File tạm | Có |
| Mật khẩu, token, API key | Lộ ra ngoài vì repo trên GitHub | Tự kiểm tra |

Được commit: `data/samples/`, `data/fixtures/`, `powerbi/*.pbix`, bảng tính đối chiếu `.xlsx`, và CSV đề bài `data/User0_credit_card_transactions.csv` (1,9 MB, 19.963 dòng) để mọi máy chạy producer và phân tích (*) cùng một file.

Lỡ commit `.env` hoặc mật khẩu: báo nhóm ngay. Đổi mật khẩu đó trước, rồi mới xóa khỏi repo. Xóa commit không làm mật khẩu hết lộ.

## 3. Pull Request

### Trước khi mở PR

| Kiểm tra | Lệnh | Bắt buộc khi |
|---|---|---|
| Lint | `make lint` | Luôn luôn |
| Unit test | `make test` | Luôn luôn |
| Unit test Spark | `make test-spark` | Sửa `src/streaming/` |
| Smoke test | `make up && make smoke` | Sửa `docker/`, `compose.yaml`, `pyproject.toml`, `uv.lock` |
| Chạy thử thật | `make produce`, `make stream`, trigger DAG… | Sửa luồng dữ liệu. Ghi lại `run_id` / `snapshot_id` |
| Cập nhật tài liệu | – | Đổi lệnh chạy, cổng, đường dẫn, cột dữ liệu |
| Cập nhật trạng thái task | Cột **Trạng thái** trong file task của mình | Task xong hoặc đang làm |

Máy không có `make`: dùng lệnh `docker compose` tương ứng trong [HOW_TO_RUN.md](HOW_TO_RUN.md) mục 7.

### Nội dung PR

Tiêu đề theo mẫu commit. Thân PR chép mẫu sau:

```markdown
## Task
A3 – Phân loại sự kiện

## Thay đổi
- ...

## Cách kiểm tra
- Lệnh đã chạy: `make test`, `make stream` + `PRODUCER_MAX_ROWS=24 make produce`
- Kết quả: run_id=..., accepted 22 / rejected 1 / fraud 1 (ảnh chụp nếu có)

## Ảnh hưởng
- [ ] Đổi hợp đồng dữ liệu (schemas.py / DATA_CONTRACT.md) → cần A duyệt
- [ ] Đổi cột đầu ra Spark → phải xóa checkpoint (ghi rõ thư mục)
- [ ] Đổi docker/ hoặc phụ thuộc → mọi người phải `docker compose up -d --build`
- [ ] Phải `make reset` (xóa dữ liệu) sau khi merge
```

### Ai duyệt

| File thay đổi | Người duyệt bắt buộc |
|---|---|
| `src/common/schemas.py`, `docs/DATA_CONTRACT.md`, `docs/PROJECT.md` | **A** + người đọc tập dữ liệu bị đổi |
| `docker/`, `compose.yaml`, `Makefile`, `dags/`, `src/export/` | **D** |
| `src/producer/`, `src/exchange_rate/` | **B** |
| `src/streaming/` | **A** |
| `powerbi/`, `docs/analysis.md` | **C** |
| Còn lại | 1 người bất kỳ |

Người viết PR không tự duyệt cho mình. Nếu người duyệt bắt buộc chính là người viết, nhờ thêm một người khác.

### Duyệt và merge

- Duyệt trong vòng **12 giờ**. Từ 12/12 (M3) trở đi: trong ngày.
- Người duyệt kéo nhánh về chạy thử khi PR đổi luồng dữ liệu hoặc hạ tầng, không chỉ đọc code.
- Merge bằng **Squash and merge**: mỗi PR thành 1 commit trên `main`, tiêu đề là tiêu đề PR.
- Người viết PR tự merge sau khi được duyệt, rồi xóa nhánh.

## 4. File dễ đụng nhau

Phân vai trong [tasks/TASKS.md](tasks/TASKS.md) đã chia thư mục theo người. Một số file dùng chung vẫn hay conflict:

| File | Quy tắc |
|---|---|
| `src/common/schemas.py` | Chỉ sửa theo quy trình [DATA_CONTRACT.md mục 7](DATA_CONTRACT.md#7-quy-trình-thay-đổi-hợp-đồng). Báo nhóm trước khi mở PR |
| `pyproject.toml`, `uv.lock` | Thêm thư viện thì commit cả hai. Conflict `uv.lock`: lấy bản của `main` rồi chạy `uv lock`, không sửa tay |
| `Makefile`, `compose.yaml`, `docker/docker-compose.yml` | Báo D trước khi sửa. Thêm target hay service ở cuối nhóm, không sắp xếp lại |
| `docs/tasks/TASKS.md` | Mỗi người chỉ sửa dòng của mình. Việc thường ngày sửa trong file task riêng |
| `powerbi/*.pbix` | File nhị phân, **không merge được**. Chỉ C sửa. Người khác cần đổi thì nhờ C |

Gặp conflict khi rebase: sửa file, `git add <file>`, `git rebase --continue`. Không chắc thì `git rebase --abort` và hỏi người viết đoạn code kia.

## 5. Triển khai

Dự án chạy hoàn toàn bằng Docker trên máy từng người. "Triển khai" ở đây là đưa code trên `main` lên cụm Docker của máy mình, của buổi ghép luồng và của máy demo.

### Ba môi trường

| Môi trường | Ở đâu | Chạy code nào | Dữ liệu |
|---|---|---|---|
| Máy cá nhân | Máy từng người | Nhánh đang làm | Dữ liệu mẫu, xóa thoải mái |
| Ghép luồng | Máy của người chủ trì buổi (mặc định A) | `main` | `run_id` riêng cho mỗi buổi |
| Demo | Máy D, dự phòng máy B | Tag `v1.0` | Chạy mới từ đầu theo README |

### Cập nhật máy sau khi `main` thay đổi

```bash
git switch main && git pull
docker compose up -d --build          # hoặc: make up (tự build lại Spark, Airflow, tools khi cần)
make smoke                            # hoặc: docker compose run --rm tools python scripts/smoke_test.py
```

Một số thay đổi cần làm thêm. PR phải ghi rõ trong mục **Ảnh hưởng**:

| PR có đổi | Phải làm thêm |
|---|---|
| Code Python trong `src/`, `dags/` | Không cần gì: thư mục được mount vào container. Job Spark đang chạy thì dừng và `make stream` lại |
| `docker/*/Dockerfile`, `requirements.txt`, `pyproject.toml`, `uv.lock` | `docker compose up -d --build` (đã có ở trên) |
| `docker/*/config/*.env`, `spark-defaults.conf` | `docker compose up -d --force-recreate <service>` |
| Cột đầu ra của Spark | Dừng stream, xóa checkpoint: `docker exec cc-namenode hdfs dfs -rm -r /credit_card/checkpoints/<tên>`, rồi chạy lại |
| Topic Kafka, thư mục HDFS | `make init` |
| `CLUSTER_ID` của Kafka, cấu hình format HDFS | `make reset` (**xóa toàn bộ dữ liệu**), rồi `make up` |

### Mốc và tag

Tại mỗi mốc, sau khi kiểm tra đạt, A gắn tag trên `main`. Nhờ tag, nhóm quay về bản chạy được gần nhất khi bản mới hỏng.

| Tag | Ngày | Điều kiện (chi tiết ở [TASKS.md mục 1](tasks/TASKS.md#1-mốc-tích-hợp)) |
|---|---|---|
| `m1` | 05/12 | Từng khối chạy riêng được |
| `m2` | 10/12 | Chạy đầu-cuối tới Power BI |
| `m3` | 12/12 | Đủ tính năng |
| `v1.0-rc` | 14/12 | Tổng duyệt M4 đạt |
| `v1.0` | 15/12 | Bản nộp |

```bash
git switch main && git pull
git tag -a m2 -m "M2: chạy đầu-cuối, run_id=run_20261210_..."
git push origin m2
```

### Đóng băng code

| Từ | Chỉ được merge |
|---|---|
| 12/12 (sau M3) | Sửa lỗi, test, tài liệu, phân tích. Không thêm tính năng |
| 14/12 (sau M4) | Sửa lỗi chặn demo, có 2 người duyệt |
| 15/12 (sau `v1.0`) | Không merge gì nữa |

### Bản bị hỏng trên `main`

1. Báo nhóm ngay, ghi lệnh và lỗi gặp phải.
2. Không sửa được trong 1 giờ thì hoàn tác: `git revert <commit>` qua một PR mới. **Không** `git reset` trên `main`.
3. Trong lúc chờ, ai cần chạy thì dùng tag gần nhất: `git switch --detach m2`.

### Chuẩn bị nộp (15/12)

1. Clone mới vào thư mục trống trên máy **không phải** của D, làm đúng theo [README](../README.md) từ đầu.
2. `make up`, `make smoke`, chạy trọn [trình tự demo](HOW_TO_RUN.md#9-trình-tự-demo-tóm-tắt), Power BI Refresh thấy số liệu.
3. Kiểm tra repo không còn `.env`, CSV thật, mật khẩu: `git ls-files | grep -Ei '\.env$|data/raw|secret'` phải không ra gì.
4. Gắn tag `v1.0`, xuất mã nguồn: `git archive --format=zip -o hd10.zip v1.0`.
5. A nộp Moodle (task X4) kèm file zip, báo cáo, slide.
