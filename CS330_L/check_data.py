import csv
import hashlib
import json
from pathlib import Path

base = Path(__file__).resolve().parent
manifest = json.loads((base / "manifest.json").read_text())
if manifest["n"] != 10000000 or manifest["start"] != "2026-12-07":
    raise ValueError("Cần chạy generate_l.py với cấu hình mặc định cho mức L.")
for name, info in manifest["files"].items():
    with (base / "raw" / (name+".csv")).open("rb") as stream:
        if hashlib.file_digest(stream, "sha256").hexdigest() != info["sha256"]:
            raise ValueError(f"Sai SHA-256: {name}.csv")
    print(name, info["rows"])

def pairs(name):
    with (base / "raw" / (name+".csv")).open() as stream:
        for row in csv.DictReader(stream):
            if name == "outcome" and not 0 <= float(row["final_score"]) <= 10:
                raise ValueError("Điểm tổng kết ngoài miền 0–10.")
            yield row["student_id"], row["section_id"]

registered = set(pairs("enrollment"))
if len(registered) != 100000 or registered != set(pairs("outcome")):
    raise ValueError("Kiểm tra khóa đăng ký và kết quả.")
if len({s for s,c in registered}) != 30000 or len({c for s,c in registered}) != 300:
    raise ValueError("Kiểm tra số sinh viên và số lớp.")
print("PASS: 30.000 sinh viên, 300 lớp, 100.000 đăng ký có kết quả.")
