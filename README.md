# Airflow Tutorial: ML Pipeline (Iris)

Dự án mẫu dùng Apache Airflow để orchestration một pipeline Machine Learning hoàn chỉnh cho bộ dữ liệu Iris: Crawl ➜ ETL ➜ Train ➜ Validate (Branch) ➜ Deploy ➜ Monitor.

Các bước và lệnh trong README này bám sát cấu trúc hiện có trong repo và docker-compose đi kèm.

---

## 1) Tổng quan
- DAG: `ml_pipeline_complete` (lịch: `0 6 * * 1` – mỗi Thứ Hai 06:00)
- Thành phần chính:
  - Crawl dữ liệu Iris từ UCI
  - ETL và thống kê dữ liệu
  - Train mô hình `RandomForestClassifier`
  - Validate theo `accuracy_threshold` (branch: deploy hoặc gửi cảnh báo retrain)
  - Deploy (mô phỏng) và Monitor tạo báo cáo
- Công nghệ: Airflow 3.x, CeleryExecutor, Redis, Postgres (qua Docker Compose)

## 2) Cấu trúc thư mục
- `docker-compose.yaml`: Mô tả toàn bộ cluster Airflow (scheduler, workers, triggerer, apiserver, redis, postgres)
- `.env`: Thiết lập `AIRFLOW_UID` (mặc định 50000)
- `config/airflow.cfg`: File cấu hình Airflow được mount vào containers
- `dags/`
  - `ml_pipeline_dag.py`: DAG chính của ML pipeline
  - `setup_ml_pipeline.py`: Script thiết lập Airflow Variables & Connections
- `data/`
  - `raw/`, `processed/`, `models/`: Dữ liệu đầu vào/đầu ra, model và thông tin deploy
  - `monitoring_report.json`: Báo cáo monitor sau khi DAG chạy xong
- `logs/`: Nhật ký Airflow (được mount ra host)
- `plugins/`, `models/`: Thư mục mở rộng (plugins/model code nếu có)

Ghi chú: `docker-compose.yaml` đặt `AIRFLOW__CORE__EXECUTOR=CeleryExecutor` (ghi đè cấu hình trong `config/airflow.cfg`).

## 3) Yêu cầu hệ thống
- Docker Desktop (hoặc Docker Engine) + Docker Compose v2
- Tối thiểu ~4GB RAM, 2 CPU cho Docker (compose có kiểm tra tài nguyên khi init)
- Cổng sử dụng:
  - Airflow UI/API: `http://localhost:8080`
  - Flower (tùy chọn): `http://localhost:5555`

## 4) Khởi động nhanh
1) Tạo/sửa `.env` (đã có sẵn):
```
AIRFLOW_UID=50000
```

2) Khởi tạo Airflow (migrate DB, tạo user admin mặc định):
```
docker compose up airflow-init
```

3) Chạy toàn bộ dịch vụ ở chế độ nền:
```
docker compose up -d
```

4) Mở giao diện Airflow:
- URL: `http://localhost:8080`
- Tài khoản mặc định (do compose tạo):
  - Username: `airflow`
  - Password: `airflow`

## 5) Thiết lập Variables & Connections
Script `dags/setup_ml_pipeline.py` tạo sẵn các Variables/Connections cần thiết cho pipeline (ví dụ: `crawl_url`, `test_size`, `random_state`, `accuracy_threshold`, `notification_email`, ...).

Chạy script bên trong container CLI:
```
docker compose run --rm airflow-cli python /opt/airflow/dags/setup_ml_pipeline.py
```

Bạn có thể kiểm tra và chỉnh trong UI: Admin ➜ Variables / Connections.

Lưu ý email: Task `retrain_alert_task` dùng `send_email()` của Airflow. Để gửi email thực tế, cần cấu hình SMTP trong `config/airflow.cfg` (mục `[smtp]`) hoặc cung cấp biến môi trường tương ứng. Nếu chưa cấu hình SMTP, việc gửi email có thể không thành công (pipeline vẫn chạy bình thường).

## 6) Chạy và theo dõi DAG
- Bật DAG `ml_pipeline_complete` trong UI, sau đó bấm "Play" để trigger thủ công; hoặc dùng CLI:
```
docker compose run --rm airflow-cli airflow dags trigger ml_pipeline_complete
```

- Xem logs trực tiếp trong UI hoặc qua Docker logs:
```
docker compose logs -f airflow-scheduler airflow-worker
```

- Kết quả đầu ra (được mount ra host tại thư mục `data/`):
  - `data/raw/iris_raw.csv`: Dữ liệu thô (crawled)
  - `data/processed/iris_processed.csv`: Dữ liệu đã ETL
  - `data/models/iris_classifier.pkl`: Mô hình đã train (joblib)
  - `data/models/deploy_info.json`: Thông tin deploy mô phỏng
  - `data/monitoring_report.json`: Báo cáo monitor cuối pipeline

## 7) Tuỳ biến pipeline
- Thay đổi lịch chạy: mở `dags/ml_pipeline_dag.py` và sửa `schedule='0 6 * * 1'`
- Điều chỉnh tham số mô hình/đánh giá qua Variables:
  - `test_size`, `random_state`, `accuracy_threshold`, `crawl_url`, `notification_email`, ...
- Kết nối dịch vụ ngoài: thêm/sửa Connections trong UI hoặc mở rộng `setup_ml_pipeline.py`

## 8) Flower (tùy chọn)
Bật Flower để theo dõi Celery workers:
```
docker compose --profile flower up -d flower
```
Truy cập: `http://localhost:5555`

## 9) Dọn dẹp
Dừng và xóa containers, network; giữ volumes:
```
docker compose down
```
Xóa cả volumes (bao gồm Postgres data, logs, dữ liệu chia sẻ):
```
docker compose down -v
```

## 10) Ghi chú quan trọng
- Executor: Compose dùng `CeleryExecutor` (đã cấu hình Redis, Postgres). Thiết lập trong `docker-compose.yaml` sẽ ghi đè `config/airflow.cfg` khi container chạy.
- Truy cập mạng: Task crawl gọi đến UCI dữ liệu Iris (`https://archive.ics.uci.edu/...`). Đảm bảo container có thể truy cập Internet.
- Quyền file: Compose đã gán `AIRFLOW_UID` để tránh file host bị `root` sở hữu. Nếu dùng Linux, có thể cân nhắc đặt `AIRFLOW_UID=$(id -u)` trong `.env`.

## 11) Tài liệu tham khảo
- (Khuyến nghị) Apache Airflow Docs: Cài đặt, DAGs, Operators, Scheduling, XCom, Variables, Connections, CeleryExecutor, Flower.

---

Chúc bạn học tốt và mở rộng pipeline theo nhu cầu thực tế!

