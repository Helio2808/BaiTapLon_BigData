"""Tạo dữ liệu LMS theo lô, thời gian lưu bằng UTC."""
import argparse
import csv
import hashlib
import json
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import numpy as np

parser = argparse.ArgumentParser()
parser.add_argument("--seed", type=int, default=42)
parser.add_argument("--n", type=int, default=10_000_000)
parser.add_argument("--batch-size", type=int, default=100000)
parser.add_argument("--start", type=date.fromisoformat, default=date(2026,12,7))
parser.add_argument("--end", type=date.fromisoformat, default=date(2027,3,1))
parser.add_argument("--output", type=Path, default=Path("raw"))
args = parser.parse_args()
if (args.end - args.start).days != 84 or args.start.weekday() or args.n < 100 or args.batch_size < 100:
    parser.error("Cần 12 tuần từ thứ Hai, ngày cuối loại trừ, n và batch-size >= 100.")
root = args.output
root.mkdir(parents=True, exist_ok=True)
rng = np.random.default_rng(args.seed)
start = datetime.combine(args.start, datetime.min.time(), timezone.utc) - timedelta(hours=7)
manifest = dict(seed=args.seed, n=args.n, start=str(args.start), end_exclusive=str(args.end),
                batch_size=args.batch_size, numpy=np.__version__, files={})
times = [(start+timedelta(minutes=i)).strftime("%Y-%m-%dT%H:%M:%SZ") for i in range(87*1440)]
students = []
sections = []
for i in range(30000):
    for c in rng.choice(300, 4 if i < 10000 else 3, replace=False):
        students.append(f"SV{i+1:05d}")
        sections.append(f"L{c+1:03d}")
assert len(set(zip(students,sections))) == 100000 and len(set(sections)) == 300
skill = rng.random(len(students))
weights = .04 + skill**2
weights /= weights.sum()

def write(name, header, rows):
    path = root / (name + ".csv")
    with path.open("w", newline="") as stream:
        writer = csv.writer(stream, lineterminator="\n")
        writer.writerow(header.split(","))
        writer.writerows(rows)
    with path.open("rb") as stream:
        checksum = hashlib.file_digest(stream, "sha256").hexdigest()
    with path.open("rb") as stream:
        count = sum(block.count(b"\n") for block in iter(lambda: stream.read(1048576), b"")) - 1
    manifest["files"][name] = dict(rows=count, bytes=path.stat().st_size, sha256=checksum)
    print(name,count,flush=True)

def due(week):
    return week*10080 + 6*1440 + 21*60

def submissions():
    for week in range(12):
        submitted = rng.random(len(students)) < .25 + .7*skill
        early = rng.random(len(students)) < .3 + .6*skill
        offsets = np.where(early, -rng.integers(1,2881,len(students)), rng.integers(1,1441,len(students)))
        grades = np.clip(3+6*skill+rng.normal(size=len(students)),0,10).round(2).tolist()
        for i in np.flatnonzero(submitted).tolist():
            yield students[i], f"{sections[i]}-B{week+1:02}", times[due(week)+offsets[i]], grades[i]

def events():
    resources = [f"R{i:02d}" for i in range(1,41)]
    declining = np.array([int(s[2:])%7 == 0 for s in students])
    for base in range(0,args.n,args.batch_size):
        size = min(args.batch_size,args.n-base)
        ids = rng.choice(len(students),size,p=weights)
        weeks = rng.integers(12,size=size)
        mask = declining[ids] & (weeks>=6) & (rng.random(size)<.8)
        weeks[mask] = rng.integers(6,size=mask.sum())
        days = rng.choice(7,size,p=np.array([1,1,1,1,2,3,4])/13)
        minutes = weeks*10080 + days*1440 + rng.integers(480,1260,size)
        durations = rng.integers(15,600,size).tolist()
        res = rng.integers(40,size=size).tolist()
        for j,(i,t) in enumerate(zip(ids.tolist(), minutes.tolist())):
            index = base+j
            slot = index%100
            if slot == 1:
                yield previous
                continue
            student = "SV_UNKNOWN" if slot == 3 else students[i]
            duration = -10 if slot == 2 else durations[j]
            received = t + (2880 if slot in (4,5) else 1)
            previous = (f"E{index+1:08d}",student,sections[i],times[t],times[received],
                        "view",resources[res[j]],duration)
            yield previous
        if (base+size)%1000000 == 0:
            print("LMS",base+size,flush=True)

write("enrollment","student_id,section_id,enroll_time,withdraw_time",
      ((s,c,times[0],"") for s,c in zip(students,sections)))
write("assignment","section_id,assignment_id,due_time",
      ((c,f"{c}-B{w+1:02}",times[due(w)]) for c in sorted(set(sections)) for w in range(12)))
write("submission","student_id,assignment_id,submitted_time,score",submissions())
final_scores = np.clip(2.2+6.7*skill+rng.normal(0,.95,len(students)),0,10).round(2)
write("outcome","student_id,section_id,final_score",zip(students,sections,final_scores.tolist()))
write("lms","event_id,student_id,section_id,event_time,ingest_time,event_type,resource_id,duration_sec",events())
assert manifest["files"]["lms"]["rows"] == args.n
(root.parent/"manifest.json").write_text(json.dumps(manifest,indent=2))
