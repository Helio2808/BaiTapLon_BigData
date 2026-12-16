import csv
import random
import itertools
from datetime import datetime, timedelta, timezone
from pathlib import Path
import hashlib
import json

root = Path(__file__).resolve().parent / "raw"
root.mkdir(exist_ok=True)
rng = random.Random(42)
start = datetime(2026, 12, 7, tzinfo=timezone(timedelta(hours=7)))
n = 1_000_000
registrations = []
for i in range(3000):
    classes = rng.sample(range(1,31), 4 if i < 1000 else 3)
    for c in classes:
        registrations.append((f"SV{i+1:04}", f"L{c:02}", rng.random()))

def timestamp(moment):
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

def score(value):
    return round(max(0,min(10,value)),2)

manifest = {"seed":42,"n":n,"start":"2026-12-07","files":{}}

def write(name,header,rows):
    path = root / (name+".csv")
    with path.open("w",newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(header.split(","))
        for count,row in enumerate(rows,1):
            writer.writerow(row)
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda:stream.read(1048576), b""):
            digest.update(chunk)
    manifest["files"][name] = dict(rows=count,bytes=path.stat().st_size,sha256=digest.hexdigest())
    print(name,count)

def events():
    weights = list(itertools.accumulate(.04+e**2 for _,_,e in registrations))
    for index in range(n):
        slot = index % 100
        if slot == 1:
            yield previous
            continue
        student,section,engagement = rng.choices(registrations,cum_weights=weights)[0]
        week = rng.randrange(12)
        if int(student[2:]) % 7 == 0 and week >= 6 and rng.random() < .8:
            week = rng.randrange(6)
        day = rng.choices(range(7),weights=[1,1,1,1,2,3,4])[0]
        moment = start+timedelta(weeks=week,days=day,hours=rng.randrange(8,21),minutes=rng.randrange(60))
        received = moment+timedelta(seconds=rng.randrange(1,120),days=2 if slot in (4,5) else 0)
        duration = -10 if slot==2 else rng.randrange(15,600)
        previous = (f"E{index+1:08}", "SV_UNKNOWN" if slot==3 else student,section,
                    timestamp(moment),timestamp(received),"view",f"R{rng.randrange(1,41):02}",duration)
        yield previous

write("enrollment","student_id,section_id,enroll_time,withdraw_time",
      ((s,c,timestamp(start),"") for s,c,_ in registrations))
deadlines = {(c,w):(f"{c}-B{w+1:02}",start+timedelta(weeks=w,days=6,hours=21))
             for c in sorted({c for _,c,_ in registrations}) for w in range(12)}
write("assignment","section_id,assignment_id,due_time",
      ((c,a,timestamp(d)) for (c,w),(a,d) in deadlines.items()))

def submissions():
    for student,section,engagement in registrations:
        for week in range(12):
            assignment,due = deadlines[section,week]
            if rng.random() < .25+.7*engagement:
                early = rng.random() < .3+.6*engagement
                hours = -rng.randint(1,48) if early else rng.randint(1,24)
                yield student,assignment,timestamp(due+timedelta(hours=hours)),score(3+6*engagement+rng.gauss(0,1))

write("submission","student_id,assignment_id,submitted_time,score",submissions())
write("outcome","student_id,section_id,final_score",
      ((s,c,score(2.2+6.7*e+rng.gauss(0,.95))) for s,c,e in registrations))
write("lms","event_id,student_id,section_id,event_time,ingest_time,event_type,resource_id,duration_sec",events())
(root.parent/"manifest.json").write_text(json.dumps(manifest,indent=2))
