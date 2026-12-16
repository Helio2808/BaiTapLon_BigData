import argparse
import csv
import random
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path


VIETNAM_TZ = timezone(timedelta(hours=7))
WEEKS = 12

HEADERS = {
    "enrollment": "student_id,section_id,enroll_time,withdraw_time",
    "assignment": "section_id,assignment_id,due_time",
    "submission": "student_id,assignment_id,submitted_time,score",
    "outcome": "student_id,section_id,final_score",
    "lms": (
        "event_id,student_id,section_id,event_time,ingest_time,"
        "event_type,resource_id,duration_sec"
    ),
}


def utc_text(value):
    return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def bounded_score(value):
    return round(max(0, min(10, value)), 2)


def write_csv(directory, name, rows):
    with (directory / f"{name}.csv").open("w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerow(HEADERS[name].split(","))
        writer.writerows(rows)


def make_events(rng, students, start, count):
    weights = [0.2 + engagement for _, _, engagement in students]
    cumulative_weights = []
    total = 0
    for weight in weights:
        total += weight
        cumulative_weights.append(total)

    previous = None
    for index in range(count):
        # Trong mỗi nhóm 100 dòng, chèn 1 bản sao, 2 lỗi và 2 dòng đến muộn.
        group_start = (index // 100) * 100
        slot = index % 100 if group_start + 100 <= count else -1

        if slot == 1:
            yield previous
            continue

        student_id, section_id, _ = rng.choices(
            students, cum_weights=cumulative_weights, k=1
        )[0]
        week = rng.randrange(WEEKS)
        day = rng.choices(range(7), weights=[1, 1, 1, 1, 2, 3, 4], k=1)[0]
        event_time = start + timedelta(
            weeks=week, days=day, hours=rng.randrange(8, 21),
            minutes=rng.randrange(60),
        )
        ingest_time = event_time + timedelta(seconds=rng.randrange(1, 120))

        if slot in (4, 5):
            ingest_time += timedelta(days=2)

        row = (
            f"E{index + 1:08d}",
            "SV_UNKNOWN" if slot == 3 else student_id,
            section_id,
            utc_text(event_time),
            utc_text(ingest_time),
            "view",
            f"R{rng.randrange(1, 41):02d}",
            -10 if slot == 2 else rng.randrange(15, 600),
        )
        yield row
        previous = row


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--n", type=int, default=20_000)
    parser.add_argument("--start", type=date.fromisoformat, default=date(2026, 12, 7))
    parser.add_argument("--output", type=Path, default=Path("data/generated"))
    args = parser.parse_args()

    if args.n < 100 or args.start.weekday() != 0:
        parser.error("--n must be at least 100 and --start must be a Monday")

    rng = random.Random(args.seed)
    start = datetime.combine(args.start, time.min, tzinfo=VIETNAM_TZ)
    sections = [f"L{number:02d}" for number in range(1, 7)]
    students = [
        (f"SV{index + 1:04d}", sections[index % len(sections)], rng.random())
        for index in range(600)
    ]
    assignments = {
        (section_id, week): (
            f"{section_id}-B{week + 1:02d}",
            start + timedelta(weeks=week, days=6, hours=21),
        )
        for section_id in sections
        for week in range(WEEKS)
    }

    args.output.mkdir(parents=True, exist_ok=True)
    write_csv(args.output, "enrollment", (
        (student_id, section_id, utc_text(start), "")
        for student_id, section_id, _ in students
    ))
    write_csv(args.output, "assignment", (
        (section_id, assignment_id, utc_text(due_time))
        for (section_id, _), (assignment_id, due_time) in assignments.items()
    ))

    submissions = []
    outcomes = []
    for student_id, section_id, engagement in students:
        for week in range(WEEKS):
            assignment_id, due_time = assignments[section_id, week]
            if rng.random() < 0.25 + 0.7 * engagement:
                on_time = rng.random() < 0.3 + 0.6 * engagement
                hours_from_deadline = -rng.randint(1, 48) if on_time else rng.randint(1, 24)
                submitted_time = due_time + timedelta(hours=hours_from_deadline)
                score = bounded_score(3 + 6 * engagement + rng.gauss(0, 1))
                submissions.append(
                    (student_id, assignment_id, utc_text(submitted_time), score)
                )

        final_score = bounded_score(2.2 + 6.7 * engagement + rng.gauss(0, 0.95))
        outcomes.append((student_id, section_id, final_score))

    write_csv(args.output, "submission", submissions)
    write_csv(args.output, "outcome", outcomes)
    write_csv(args.output, "lms", make_events(rng, students, start, args.n))
    print(f"Generated {args.n:,} LMS rows in {args.output}. Seed: {args.seed}")


if __name__ == "__main__":
    main()