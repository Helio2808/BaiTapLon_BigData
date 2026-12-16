# CS330 – Phân tích dữ liệu học tập LMS

Bài tập lớn môn Dữ liệu lớn (CS330), mã sinh viên A44640. Hệ thống sử dụng dữ liệu học tập mô phỏng để thống kê hoạt động theo tuần, phát hiện sinh viên cần hỗ trợ và dự báo nguy cơ không đạt học phần.

## 1. Mục tiêu và quy mô

| Chỉ tiêu | S | L |
| --- | ---: | ---: |
| Sự kiện LMS | 1.000.000 | 10.000.000 |
| Sinh viên giả lập | 3.000 | 30.000 |
| Lớp học phần | 30 | 300 |
| Đăng ký học phần | 10.000 | 100.000 |
| Tuần học | 12 | 12 |
| Bài tập | 360 | 3.600 |
| Bản ghi KPI dự kiến | 120.000 | 1.200.000 |

Dữ liệu sử dụng seed 42; không sử dụng thông tin sinh viên thật. Phiên bản thử nghiệm ban đầu gồm tập mẫu và bộ 20.000 sự kiện. Mức M (5 triệu sự kiện) và phép đo benchmark lặp lại cần hoàn thiện riêng.

## 2. Công nghệ

- Python 3.11, PySpark 3.5.7 (DataFrame, Spark SQL, Spark MLlib).
- Hadoop HDFS lưu trữ dữ liệu CSV và Parquet.
- Java 17; Ubuntu WSL2 trên Windows, Spark local và HDFS một NameNode/một DataNode (môi trường mô phỏng, không phải cụm nhiều máy).
- NumPy, pandas, HTML/CSS/JavaScript; dashboard tương tác chạy bằng trình duyệt.
- Git/GitHub quản lý mã nguồn.

## 3. Cấu trúc repository

```text
A44640_DuLieuLon/
├── README.md
├── .gitignore
├── .gitattributes
├── requirements.txt
├── data/
│   ├── sample/           # Tập nhỏ kiểm tra nghiệp vụ
│   └── generated/        # Bộ dữ liệu thử nghiệm ban đầu
├── generator/
│   └── generate_lms.py
├── src/
│   ├── clean_lms.py
│   └── weekly_metrics.py
├── CS330_S/
│   ├── generate_s.py
│   ├── clean_lms.py
│   ├── weekly_metrics.py
│   ├── bao_cao.py
│   ├── mau.html
│   ├── manifest.json
│   ├── chay.sh
│   └── raw/
└── CS330_L/
    ├── generate_l.py
    ├── check_data.py
    ├── clean_lms.py
    ├── weekly_metrics.py
    ├── bao_cao.py
    ├── mau.html
    ├── manifest.json
    ├── requirements.txt
    ├── chay.sh
    └── raw/
```

Thư mục `src`, `generator` và `data` giữ lại các bước phát triển ban đầu. Hai thư mục S/L có pipeline riêng. Các file dashboard HTML đã xuất (nếu có) có thể mở trực tiếp bằng Chrome.

## 4. Dữ liệu đầu vào

| File | Ý nghĩa | Khóa chính/liên kết logic |
| --- | --- | --- |
| lms.csv | Nhật ký sự kiện, thời gian truy cập, tài nguyên, thời lượng | event_id; student_id, section_id |
| enrollment.csv | Thời gian đăng ký/rút học phần | student_id, section_id, enroll_time |
| assignment.csv | Bài tập và hạn nộp | assignment_id, section_id |
| submission.csv | Bài nộp, thời điểm nộp và điểm | student_id, assignment_id |
| outcome.csv | Điểm tổng kết dùng làm nhãn học máy | student_id, section_id |

`manifest.json` ghi seed, số dòng, kích thước và SHA-256 của dữ liệu đã tạo. Hai file `CS330_S/raw/lms.csv` và `CS330_L/raw/lms.csv` không đưa lên Git vì kích thước lớn; dùng generator để tạo lại chúng cùng với các CSV liên quan. Khi tạo lại, manifest cũng được cập nhật. Phiên bản NumPy/Python khác nhau có thể làm dữ liệu mô phỏng khác với manifest ban đầu; luôn dùng manifest đi kèm bộ vừa sinh.

## 5. Kiến trúc và chức năng

```mermaid
flowchart LR
    A[Generator CSV] --> B[HDFS raw]
    B --> C[clean_lms.py]
    C --> D[HDFS Parquet phân loại]
    D --> E[weekly_metrics.py]
    B --> E
    E --> F[HDFS KPI theo tuần]
    F --> G[bao_cao.py - Spark MLlib]
    B --> G
    G --> H[Dashboard HTML]
```

1. **F01 – Làm sạch:** kiểm tra khóa, timestamp, thời lượng, đăng ký tại thời điểm sự kiện; phân loại VALID, ERROR, DUPLICATE; kiểm tra tổng đầu vào bằng tổng các nhóm.
2. **F02 – KPI:** ngày hoạt động, tài nguyên riêng biệt, thời lượng, số bài đến hạn, tỷ lệ nộp đúng hạn. Tuần không có bài đến hạn có tỷ lệ NA.
3. **F03 – Cảnh báo:** hai tuần liên tiếp đều có dưới 2 ngày hoạt động và tỷ lệ nộp đúng hạn dưới 50%.
4. **F04 – Học máy:** Logistic Regression dự báo điểm tổng kết dưới 4 tại cuối tuần 6. Đặc trưng lấy từ KPI tuần 1–6; chia train/test theo student_id, so sánh với luật cảnh báo. Các điểm bài nộp được kiểm tra trong bước KPI.
5. **F05 – Trực quan:** lọc lớp học phần, tuần học; xem cảnh báo, chất lượng dữ liệu và Precision, Recall, F1, PR-AUC của mô hình.

## 6. Hướng dẫn chạy

### 6.1. Chuẩn bị môi trường

Yêu cầu Ubuntu WSL2, Java 17, Hadoop HDFS đã được cài đặt và cấu hình, Python 3.11. Trên máy thực hành, file cấu hình môi trường là `~/.cs330-hdfs-env`; biến `HADOOP_HOME`, `JAVA_HOME`, `PATH` và `fs.defaultFS=hdfs://localhost:9000` phải phù hợp với máy sử dụng.

Clone repo:

```bash
git clone https://github.com/Helio2808/BaiTapLon_BigData.git
cd BaiTapLon_BigData
```

Nếu chưa có môi trường ảo:

```bash
python3.11 -m venv ~/.venvs/cs330
source ~/.venvs/cs330/bin/activate
python -m pip install -r requirements.txt
```

Nếu đã có môi trường, chỉ cần kích hoạt và cài các thư viện còn thiếu.

```bash
source ~/.cs330-hdfs-env
source ~/.venvs/cs330/bin/activate
hdfs --daemon start namenode
hdfs --daemon start datanode
jps
hdfs dfsadmin -report
```

Cần có một Live DataNode trước khi chạy. Không format lại NameNode sau khi đã lưu dữ liệu.

### 6.2. Mức S – 1 triệu sự kiện

Từ thư mục gốc repository:

```bash
cd CS330_S
python -u generate_s.py
bash chay.sh
```

Generator thực hiện lại toàn bộ dữ liệu S, tạo manifest phù hợp. Script đưa dữ liệu lên `/cs330/lms_s/raw`, phân loại, tính KPI, huấn luyện và xuất `LMS_HDFS_S.html`.

### 6.3. Mức L – 10 triệu sự kiện

Từ thư mục gốc repository:

```bash
cd CS330_L
python -u generate_l.py
python check_data.py
bash chay.sh
```

Generator mặc định tạo 10 triệu LMS, 30.000 sinh viên, 300 lớp, 100.000 lượt đăng ký trong 12 tuần. Nếu đã có đầy đủ dữ liệu hợp lệ thì không cần sinh lại. HDFS cần đủ dung lượng cho CSV và Parquet. Script ghi vào `/cs330/lms_l`, xuất `LMS_HDFS_L.html`.

### 6.4. Chạy từng bước để demo (L)

Sau khi đã đưa các CSV lên HDFS, tại thư mục `CS330_L`:

```bash
export SPARK_LOCAL_IP=127.0.0.1
export LMS_ROOT=hdfs://localhost:9000/cs330/lms_l
export PYSPARK_SUBMIT_ARGS="--driver-memory 2g pyspark-shell"

python -u clean_lms.py
python -u weekly_metrics.py
python -u bao_cao.py --root "$LMS_ROOT" --output LMS_HDFS_L.html
```

Mở dashboard bằng Chrome từ Windows; có thể dùng `explorer.exe .` trong WSL.

## 7. Kết quả tham khảo

Với bộ L đã kiểm thử bằng Spark local:

| Chỉ tiêu | Giá trị |
| --- | ---: |
| Input | 10.000.000 |
| Valid | 9.700.000 |
| Error | 200.000 |
| Duplicate | 100.000 |
| Reconciliation | PASS |
| KPI | 1.200.000 |

| Đánh giá tập kiểm tra | Logistic Regression | Luật cảnh báo |
| --- | ---: | ---: |
| Precision | 76,20% | 83,43% |
| Recall | 79,17% | 28,05% |
| F1 | 77,66% | 41,98% |
| PR-AUC | 82,45% | 63,14% |

Kết quả trên là của dữ liệu mô phỏng đã kiểm thử bằng Spark local, không phải số đo hiệu năng HDFS trên máy khác. Chạy thực tế để thu thập ảnh màn hình và số liệu cho báo cáo. Mô hình chỉ minh họa học máy, không xác nhận hiệu quả trên sinh viên thật.

## 8. Hướng phát triển

Bổ sung benchmark S/M/L với ít nhất ba lần chạy mỗi cấu hình, ghi median thời gian xử lý, thông lượng, cấu hình máy, dung lượng và số phân vùng; so sánh trước/sau tối ưu với cùng dữ liệu. Hoàn thiện kiểm thử các trường hợp biên và đánh giá trên dữ liệu thực được phép sử dụng.
