#!/usr/bin/env bash
set -eo pipefail
cd "$(dirname "$0")"
source ~/.cs330-hdfs-env
source ~/.venvs/cs330/bin/activate
export SPARK_LOCAL_IP=127.0.0.1
export LMS_ROOT=hdfs://localhost:9000/cs330/lms_l
export PYSPARK_SUBMIT_ARGS="--driver-memory 2g pyspark-shell"
if ! python -c 'import numpy,pandas,pyspark; from pyspark.ml.functions import vector_to_array' 2>/dev/null; then
    ~/.local/bin/uv pip install --python "$VIRTUAL_ENV/bin/python" -r requirements.txt
fi
hdfs dfs -mkdir -p "$LMS_ROOT/raw"
if [[ ! -f manifest.json ]]; then
    python -u generate_l.py
fi
python check_data.py
echo "1/4 - Upload HDFS"
hdfs dfs -put -f raw/{assignment,enrollment,lms,outcome,submission}.csv "$LMS_ROOT/raw/"
echo "2/4 - Clean"
python -u clean_lms.py
echo "3/4 - Weekly KPI"
python -u weekly_metrics.py
echo "4/4 - MLlib"
python -u bao_cao.py --root "$LMS_ROOT" --output LMS_HDFS_L.html
