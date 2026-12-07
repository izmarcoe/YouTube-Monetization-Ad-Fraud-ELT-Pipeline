import os
import glob
import json
import uuid
import random
from datetime import datetime, timezone, timedelta
from faker import Faker

fake = Faker()

BOT_USER_AGENTS = [
    "HeadlessChrome/114.0.5735.199",
    "Python-urllib/3.10",
    "curl/7.88.1",
]


def get_latest_video_ids():
    files = sorted(glob.glob("data/youtube_raw_*.json"))
    if not files:
        return [f"vid_{i}" for i in range(10)]
    with open(files[-1], "r", encoding="utf-8") as f:
        videos = json.load(f)
    return [v["id"] for v in videos if "id" in v]


def generate_clickstream(num_events=500):
    video_ids = get_latest_video_ids()
    events = []
    now = datetime.now(timezone.utc)

    for _ in range(num_events):
        is_bot = random.random() < 0.12  # ~12% fraud/bot traffic
        duration = round(random.uniform(60.0, 600.0), 2)
        event_ts = now - timedelta(seconds=random.randint(0, 3600))

        if is_bot:
            fraud_type = random.choice(["fast_click", "overflow", "bot_ua", "ip_flood"])
            event_type = "ad_click" if fraud_type in ("fast_click", "ip_flood") else random.choice(["impression", "ad_click", "skip"])
            watch_time = round(random.uniform(0.05, 0.8), 2) if fraud_type == "fast_click" else (
                round(duration * random.uniform(2.1, 4.0), 2) if fraud_type == "overflow" else round(random.uniform(5.0, 120.0), 2)
            )
            ip_addr = "198.51.100.24" if fraud_type == "ip_flood" else fake.ipv4()
            user_agent = random.choice(BOT_USER_AGENTS) if fraud_type == "bot_ua" else fake.user_agent()
        else:
            event_type = random.choices(["impression", "ad_click", "skip"], weights=[0.6, 0.15, 0.25])[0]
            watch_time = round(random.uniform(3.0, duration), 2)
            ip_addr = fake.ipv4()
            user_agent = fake.user_agent()

        events.append({
            "event_id": str(uuid.uuid4()),
            "video_id": random.choice(video_ids),
            "session_id": str(uuid.uuid4()),
            "viewer_id": fake.sha1()[:12],
            "ip_address": ip_addr,
            "user_agent": user_agent,
            "event_type": event_type,
            "watch_time_seconds": watch_time,
            "video_duration_seconds": duration,
            "ad_cost_usd": round(random.uniform(0.01, 0.25), 4),
            "event_timestamp": event_ts.isoformat(),
        })

    os.makedirs("data", exist_ok=True)
    timestamp = now.strftime("%Y%m%d_%H%M%S")
    output_path = f"data/clickstream_{timestamp}.json"

    with open(output_path, "w", encoding="utf-8") as f:
        json.dump(events, f, indent=2)

    print(f"Generated {len(events)} clickstream events -> {output_path}")
    return output_path


if __name__ == "__main__":
    generate_clickstream()