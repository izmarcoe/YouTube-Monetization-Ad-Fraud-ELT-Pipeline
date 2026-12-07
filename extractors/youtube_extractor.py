import os
import json
from datetime import datetime, timezone
from dotenv import load_dotenv
from googleapiclient.discovery import build


def extract_youtube_trending():
    load_dotenv()
    api_key = os.getenv("YOUTUBE_API_KEY")
    if not api_key:
        raise ValueError("YOUTUBE_API_KEY not found in .env")

    youtube = build("youtube", "v3", developerKey=api_key)

    request = youtube.videos().list(
        part="snippet,statistics,contentDetails",
        chart="mostPopular",
        regionCode="US",
        maxResults=50,
    )
    response = request.execute()
    items = response.get("items", [])

    os.makedirs("data", exist_ok=True)
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    output_path = f"data/youtube_raw_{timestamp}.json"

    with open(output_path, "w", encoding="utf-8") as f:
        json.dump(items, f, indent=2)

    print(f"Saved {len(items)} videos to {output_path}")
    return output_path


if __name__ == "__main__":
    extract_youtube_trending()