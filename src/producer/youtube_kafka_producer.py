import threading
import time
import json
import logging
from googleapiclient.discovery import build
from kafka import KafkaProducer
from kafka.errors import KafkaError
from googleapiclient.errors import HttpError
from dotenv import load_dotenv
import os
import sys
import signal

# -------------------- CONFIG --------------------
BASE_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
ENV_PATH = os.path.join(BASE_DIR, "config", ".env")
load_dotenv(ENV_PATH)

YOUTUBE_API_KEY = os.getenv("YOUTUBE_API_KEY")
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
RAW_TOPIC = os.getenv("RAW_TOPIC", "chat_raw")
ENRICHED_TOPIC = os.getenv("ENRICHED_TOPIC", "chat_enriched")
MAX_THREADS = 8
# ------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(threadName)s - %(message)s"
)


def create_youtube_client():
    """Initialize YouTube API client using developer key."""
    if not YOUTUBE_API_KEY:
        logging.error("❌ Missing YOUTUBE_API_KEY in environment variables.")
        sys.exit(1)
    try:
        youtube = build("youtube", "v3", developerKey=YOUTUBE_API_KEY)
        return youtube
    except Exception as e:
        logging.error(f"❌ Failed to create YouTube API client: {e}")
        raise


def create_kafka_producer():
    """Create Kafka producer with retries and JSON serialization."""
    try:
        producer = KafkaProducer(
            bootstrap_servers=[KAFKA_BROKER],
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            retries=5,
            linger_ms=50,
            acks="1"
        )
        logging.info(f"✅ Connected to Kafka at {KAFKA_BROKER}")
        return producer
    except KafkaError as e:
        logging.error(f"❌ Failed to connect to Kafka broker: {e}")
        raise


def fetch_live_chat_id(youtube, video_id):
    """Fetch liveChatId for a given YouTube live stream."""
    try:
        response = youtube.videos().list(
            part="liveStreamingDetails",
            id=video_id
        ).execute()

        items = response.get("items", [])
        if not items:
            logging.warning(f"⚠️ No live stream found for video ID: {video_id}")
            return None

        live_chat_id = items[0]["liveStreamingDetails"].get("activeLiveChatId")
        if not live_chat_id:
            logging.warning(f"⚠️ Video {video_id} is not currently live.")
            return None

        logging.info(f"✅ Fetched liveChatId for video {video_id}")
        return live_chat_id
    except HttpError as e:
        logging.error(f"🚫 YouTube API Error: {e}")
        return None
    except Exception as e:
        logging.error(f"❌ Unexpected error fetching liveChatId: {e}")
        return None


def stream_chat_messages(video_id, producer, stop_event):
    """Stream live chat messages and send them to Kafka."""
    youtube = create_youtube_client()
    live_chat_id = fetch_live_chat_id(youtube, video_id)

    if not live_chat_id:
        logging.error(f"❌ Skipping video {video_id}: No active live chat.")
        return

    next_page_token = None
    logging.info(f"▶️ Started streaming chat for video: {video_id}")

    while not stop_event.is_set():
        try:
            response = youtube.liveChatMessages().list(
                liveChatId=live_chat_id,
                part="id,snippet,authorDetails",
                pageToken=next_page_token or "",
            ).execute()

            messages = response.get("items", [])
            for msg in messages:
                data = {
                    "_id": msg["id"],
                    "timestamp": msg["snippet"]["publishedAt"],
                    "author": msg["authorDetails"]["displayName"],
                    "message": msg["snippet"]["displayMessage"],
                    "video_id": video_id,
                }

                # Publish to Kafka
                producer.send(RAW_TOPIC, value=data)
                producer.send(ENRICHED_TOPIC, value=data)
                logging.info(f"💬 Sent: {data['author']}: {data['message'][:50]}")

            next_page_token = response.get("nextPageToken")
            delay = response.get("pollingIntervalMillis", 2000) / 1000.0
            time.sleep(delay)

        except KeyboardInterrupt:
            logging.info(f"🛑 Interrupted streaming for {video_id}")
            break
        except HttpError as e:
            logging.error(f"🚫 YouTube API Error (video {video_id}): {e}")
            time.sleep(5)
        except Exception as e:
            logging.error(f"⚠️ Error in video {video_id} stream: {e}")
            time.sleep(5)

    logging.info(f"✅ Stream ended for video {video_id}")


def start_single_stream():
    """Start a single live chat stream."""
    video_id = input("🎥 Enter YouTube Live Video ID: ").strip()
    stop_event = threading.Event()

    producer = create_kafka_producer()
    signal.signal(signal.SIGINT, lambda s, f: stop_event.set())

    stream_chat_messages(video_id, producer, stop_event)


def start_multiple_streams():
    """Stream multiple YouTube live chats in parallel threads."""
    num_ids = int(input(f"🔢 How many stream IDs (max {MAX_THREADS})? "))
    num_ids = min(num_ids, MAX_THREADS)

    video_ids = [input(f"🎥 Enter Video ID #{i+1}: ").strip() for i in range(num_ids)]
    producer = create_kafka_producer()
    stop_event = threading.Event()

    threads = []
    for vid in video_ids:
        t = threading.Thread(target=stream_chat_messages, args=(vid, producer, stop_event), daemon=True)
        threads.append(t)
        t.start()
        logging.info(f"🧵 Started thread for stream ID: {vid}")

    signal.signal(signal.SIGINT, lambda s, f: stop_event.set())

    for t in threads:
        t.join()


def main_menu():
    """CLI menu for streaming options."""
    while True:
        print("\n📺 YOUTUBE → KAFKA STREAMING MENU 📺")
        print("1️⃣  Stream single YouTube live chat")
        print("2️⃣  Stream multiple YouTube live chats (threads)")
        print("3️⃣  Exit")
        choice = input("Select option: ").strip()

        if choice == "1":
            start_single_stream()
        elif choice == "2":
            start_multiple_streams()
        elif choice == "3":
            print("👋 Goodbye!")
            break
        else:
            print("Invalid option. Try again.")


if __name__ == "__main__":
    main_menu()
