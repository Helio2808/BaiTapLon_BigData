#!/usr/bin/env bash
set -eo pipefail
cd "$(dirname "$0")"
source ~/.cs330-hdfs-env
source ~/.venvs/cs330/bin/activate
export SPARK_LOCAL_IP=127.0.0.1
python -c "import pyspark, numpy"
python - <<'PY'
import json
import hashlib
from pathlib import Path
manifest = json.loads(Path("manifest.json").read_text())
for name, info in manifest["files"].items():
    path = Path("raw") / (name + ".csv")
    with path.open("rb") as stream:
        if hashlib.file_digest(stream,"sha256").hexdigest() != info["sha256"]:
            raise ValueError(f"File thay doi: {path}")
PY
root=hdfs://localhost:9000/cs330/lms_s
hdfs dfs -mkdir -p "$root/raw"
hdfs dfs -put -f raw/*.csv "$root/raw/"
rows=$(hdfs dfs -cat "$root/raw/lms.csv" | wc -l)
echo "LMS tren HDFS (gom tieu de): $rows"
test "$rows" -eq 1000001
python -u clean_lms.py
python -u weekly_metrics.py
python -u bao_cao.py --output LMS_HDFS_S.html
