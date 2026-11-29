# Bàn giao người 3 — Automated Event Detection (batch MVP)

## 1. Luồng và phạm vi

Silver hoàn chỉnh (người 2) → 3 Curated Parquet → kiểm tra `_SUCCESS` → snapshot bất biến + `ready.json` → watcher (người 3) → AQ + Fire → ERA5 context → validate → công bố atomically `events.json` → checkpoint → dashboard đọc lại.

Giữ nguyên 3 bảng và Event JSON contract v1. Đây là **đề xuất handoff mới**, cần người 2 duyệt; không thay thế ingestion manifest. Không sửa thuật toán/threshold khoa học. Mức severity vẫn `undetermined`. ERA5 được tổng hợp theo trung bình các giá trị hữu hạn trên các bản ghi chứng cứ có context, từng biến riêng, `context_method=mean_available_evidence_rows_v1`; mưa không phải tổng lượng mưa cả event, không có dữ liệu thì null. Không suy luận nguyên nhân.

**Cơ chế incremental hiện tại là theo batch:** bỏ qua batch đã commit, đọc toàn bộ snapshot tích lũy cho batch mới. Không phải incremental theo từng row/partition hoặc Spark Streaming. Lý do: AQ có thể nối chuỗi qua nhiều batch, cụm ST-DBSCAN có thể mở rộng/gộp/tách khi điểm nóng hoặc backfill đến. Recompute snapshot đúng hơn ghép Event theo ID một cách mù quáng. Mỗi snapshot phải chứa toàn bộ phạm vi lịch sử muốn hiển thị; không giao chỉ các row delta. Lịch sử các phiên bản kết quả lưu riêng, còn dashboard hiển thị sự kiện hiện hành (không trùng phiên bản cũ).

## 2. Chuẩn bị (Windows PowerShell, từ thư mục repo)

Python 3.11 hoặc 3.12, Java 17 và JAVA_HOME phù hợp Spark 3.5.8. Máy có đủ RAM/disk. Nếu chưa có môi trường:

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -e ".[processing,dashboard,test]"
```

Không cần API key để chạy event/dashboard. Nếu dùng panel LLM, cài thêm `.[llm]` và cấu hình secrets local theo `.streamlit/secrets.toml.example`. Không commit keys.

## 3. Chạy tự động với dữ liệu thật

**Terminal 1 (người 3):** để watcher chạy nền trong terminal/dịch vụ đang hoạt động.

```powershell
.\.venv\Scripts\python.exe -m src.events.cli watch --interval 30
```

**Terminal 2:** chạy dashboard.

```powershell
.\.venv\Scripts\python.exe -m streamlit run src/dashboard/app.py
```

**Người 2:** khi toàn bộ Silver của cùng một phiên bản đã hoàn thành, gọi lệnh sau như **bước cuối của job xử lý Silver**. Không cần người 3 chạy tay. Lệnh tự xây dựng đủ ba Curated tables từ Silver và xuất snapshot chỉ khi cả ba thành công:

```powershell
$seq = [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()
.\.venv\Scripts\python.exe -m src.processing.cli run-curated --batch-id "batch-$seq" --sequence $seq
```

Nếu người 2 đã tự tạo đủ ba bảng Curated bằng cách khác, thay bước trên bằng:

```powershell
$seq = [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()
.\.venv\Scripts\python.exe -m src.events.cli publish --batch-id "batch-$seq" --sequence $seq
```

Hai cách thay thế nhau, không chạy cả hai cho cùng một lần cập nhật. `run-curated` dùng bản sao Silver tạm và không xóa Curated cũ; phải dừng mọi ghi Silver trong lúc chạy/copy. `publish` mặc định đọc `data/curated` hoặc dùng `--curated-dir PATH`; ba bảng phải có `_SUCCESS` và Parquet. Người 2 phải đảm bảo chúng cùng phiên bản và đã qua kiểm tra, không ghi song song khi publish. Cả hai lệnh yêu cầu một producer, ID duy nhất và sequence tăng dần. Tích hợp lệnh vào scheduler/job hiện có của nhóm; ZIP này chưa tự lên lịch ingestion hoặc raw-to-silver.

Watcher phát hiện snapshot mới trong lần poll tiếp theo, sau đó dashboard kiểm tra nội dung JSON mỗi 15 giây (khi đang mở phiên). Có thể tắt auto refresh bằng toggle trên sidebar. Không gọi Gemini/Groq khi auto refresh; chỉ gọi khi nhấn nút.

Nếu chỉ muốn xử lý hết batch đang chờ một lần:

```powershell
.\.venv\Scripts\python.exe -m src.events.cli run
```

`--batches-dir` có thể là đường dẫn chung tuyệt đối; đặt giống nhau ở producer và consumer. Ví dụ cùng ổ đĩa hoặc shared filesystem có atomic rename và đảm bảo hoàn tất đồng bộ. Không chạy watcher từ GitHub Actions runner rồi kỳ vọng local tự nhìn thấy file; cloud/object store cần lớp chuyển giao riêng (upload parquet hoàn chỉnh, kiểm checksum, publish manifest cuối) chưa triển khai. Không dùng chung SQLite state qua mạng; một máy người 3 giữ state/output local.

## 4. Test độc lập chưa cần người 2

```powershell
.\.venv\Scripts\python.exe -m src.events.cli fixture-run
$env:EVENT_DASHBOARD_FIXTURE = "1"
.\.venv\Scripts\python.exe -m streamlit run src/dashboard/app.py
```

Fixture gốc có 1 AQ candidate (không đủ 2 giờ liên tiếp) và 2 điểm nóng cùng cụm, nên mong đợi 1 Fire Event. File output demo riêng, không ghi đè `data/events/events.json`. Dashboard hiển thị cảnh báo SYNTHETIC TEST ONLY. Sau khi demo xong, bỏ biến môi trường để trở về dữ liệu thật:

```powershell
Remove-Item Env:EVENT_DASHBOARD_FIXTURE -ErrorAction SilentlyContinue
```

## 5. File và trạng thái

```text
data/curated_batches/batch-<id>/
  air_quality_context_hourly/part-*.parquet
  air_quality_baseline/part-*.parquet
  fire_hotspots_context/part-*.parquet
  ready.json
data/events/
  events.json                    # contract hiện hành, dashboard chỉ đọc file này
  checkpoint.json                # batch cuối, sequence, event_count, checksum
  history/batch-<id>/events.json # lưu phiên bản theo batch
  .writer.sqlite3                # khóa một writer trên cùng máy
```

Manifest chứa protocol `curated_snapshot_v1`, `status=SUCCESS`, `mode=full_snapshot`, `batch_id`, `sequence`, `completed_at_utc`, `files` (đường dẫn tương đối và SHA256 từng file). Snapshot hoàn chỉnh được đổi tên từ staging cùng filesystem; không sửa snapshot đã công bố. Consumer kiểm checksum trước và sau đọc. Mọi bảng dùng UTC, kiểm tên và kiểu cột theo contract. `events.json` được thay thế atomically chỉ sau validate; checkpoint ghi sau output. Nếu lỗi detection/load thì không ghi output mới, checkpoint batch lỗi không tăng; watcher thử lại. Nếu process chết giữa output và checkpoint, lần sau có thể chạy lại cùng batch; output xác định lại thay vì append trùng. Nếu checkpoint hợp lệ và file hiện hành mất/hỏng, có thể phục hồi từ archive. `[]` là batch thành công hợp lệ.

Cần giữ manifest của các sequence đã dùng để tránh tái sử dụng ID; sao lưu archive, checkpoint và dữ liệu. Không tự xóa/sửa checkpoint để bỏ qua lỗi. Khi sửa dữ liệu nguồn hoặc config thuật toán, publish batch mới (sequence mới). Nếu batch bị hỏng, khôi phục đúng snapshot/checksum hoặc thống nhất xử lý với nhóm trước khi vận hành lại; batch lỗi chặn batch tiếp theo.

## 6. Kiểm thử và giới hạn

```powershell
.\.venv\Scripts\python.exe -m pytest -q tests/test_event_pipeline.py tests/test_event_pipeline_spark.py tests/test_aq_detection.py tests/test_aq_event_builder.py tests/test_fire_clustering.py tests/test_fire_detection.py tests/test_fire_event_builder.py tests/test_llm_service.py tests/test_foundation.py tests/test_decisions_v1_1.py
```

Test điều phối sử dụng loader giả lập và file placeholder, không phải đọc Parquet thực. `test_event_pipeline_spark.py` là test tích hợp dùng Spark ghi/đọc Parquet thực từ record synthetic; cần Java và PySpark tương thích. Không dùng fixture để báo hiệu năng Big Data hoặc dữ liệu quan trắc thật.

Kết quả khi bàn giao: **104 passed, 1 skipped** (Spark không cài). Môi trường kiểm thử Python 3.13.5 ngoài phiên bản repo hỗ trợ, chỉ xác minh phần Python thuần; không xác minh Spark, Streamlit hay API LLM live. Full suite gặp 6 lỗi collect do thiếu PySpark ở các test processing. Dashboard chưa được chạy trình duyệt. Cần chạy lại test trên Python 3.11/3.12 + Java 17 và dữ liệu người 2 thực tế trước khi merge.

Giới hạn MVP: Spark đọc Parquet nhưng thuật toán Python hiện thu dữ liệu về driver; guard 100.000 row/bảng và 5.000 fire candidates (có thể cấu hình, không phải benchmark). ST-DBSCAN hiện O(n²), không phù hợp quy mô lớn; cần tối ưu spatial/time partition và xử lý dữ liệu cập nhật đúng biên. Snapshot copy/hash tốn disk và I/O; chưa có retention policy. Đây chưa phải pipeline raw → dashboard hoàn chỉnh, chưa đồng bộ cloud tự động. Chưa chạy/đo latency thực tế.
