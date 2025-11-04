"""
youtube_api_client.py
Low-level YouTube Live Chat client + polling loop (no Kafka).
- get_live_chat_id(video_id): obtains liveChatId from a live video id
- poll_live_chat(...) : polling loop to fetch messages and yield normalized message dicts
"""

import time
import requests
from loguru import logger
from typing import Optional, Generator, Dict

# Constants for backoff
INITIAL_BACKOFF_SEC = 1.0
MAX_BACKOFF_SEC = 60.0
BACKOFF_MULTIPLIER = 2.0
MAX_RETRIES = 6

YT_VIDEOS_URL = "https://www.googleapis.com/youtube/v3/videos"
YT_LIVECOMPONENT_URL = "https://www.googleapis.com/youtube/v3/liveChat/messages"

def get_live_chat_id(api_key: str, video_id: str, timeout: int = 10) -> Optional[str]:
    """
    Given a YouTube video id, fetch the activeLiveChatId from videos.list -> liveStreamingDetails.
    Returns liveChatId string or None if not found / not live.
    Retries with backoff for transient network errors.
    """
    params = {
        "part": "liveStreamingDetails",
        "id": video_id,
        "key": api_key
    }

    backoff = INITIAL_BACKOFF_SEC
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            resp = requests.get(YT_VIDEOS_URL, params=params, timeout=timeout)
            if resp.status_code == 200:
                data = resp.json()
                items = data.get("items", [])
                if not items:
                    logger.warning(f"Video id '{video_id}' returned no items (not found or private).")
                    return None
                details = items[0].get("liveStreamingDetails", {})
                live_chat_id = details.get("activeLiveChatId")
                if not live_chat_id:
                    logger.warning(f"Video id '{video_id}' appears not to be a live stream or has no activeLiveChatId.")
                    return None
                logger.info(f"Obtained liveChatId for video {video_id}: {live_chat_id}")
                return live_chat_id
            elif resp.status_code in (403, 429):
                # Quota or rate limit - escalate backoff
                logger.error(f"YouTube API returned {resp.status_code} for get_live_chat_id. "
                             f"Response: {resp.text[:300]}")
                # these are often persistent; break to avoid rapid retries
                return None
            else:
                logger.warning(f"Unexpected status {resp.status_code} from YouTube API. Retrying...")
        except requests.RequestException as e:
            logger.error(f"Network error while getting liveChatId: {e}")

        logger.info(f"Retrying get_live_chat_id in {backoff:.1f}s (attempt {attempt}/{MAX_RETRIES})")
        time.sleep(backoff)
        backoff = min(backoff * BACKOFF_MULTIPLIER, MAX_BACKOFF_SEC)

    logger.error("Exceeded max retries getting live chat id.")
    return None


def poll_live_chat(api_key: str,
                   live_chat_id: str,
                   stop_event,
                   output_file: Optional[str] = None,
                   initial_page_token: Optional[str] = None,
                   max_messages: Optional[int] = None) -> Generator[Dict, None, None]:
    """
    Polls the YouTube Live Chat endpoint for a given live_chat_id.
    Yields message dictionaries with normalized fields:
      {
        "message_id": str,
        "timestamp": ISO8601 str,
        "author": str,
        "text": str,
        "video_live_chat_id": str
      }

    stop_event: threading.Event-like; polling stops when set.
    output_file: if provided, appends JSON-lines of messages to that file for offline tests.
    max_messages: optionally stop after n messages (useful for unit testing).
    """

    params = {
        "liveChatId": live_chat_id,
        "part": "snippet,authorDetails",
        "maxResults": 200,  # max allowed
        "key": api_key
    }

    page_token = initial_page_token
    if page_token:
        params["pageToken"] = page_token

    seen_message_ids = set()
    yielded = 0
    backoff = INITIAL_BACKOFF_SEC

    while not stop_event.is_set():
        try:
            resp = requests.get(YT_LIVECOMPONENT_URL, params=params, timeout=20)
            status = resp.status_code

            if status == 200:
                backoff = INITIAL_BACKOFF_SEC  # reset backoff on success
                data = resp.json()

                items = data.get("items", [])
                polling_millis = data.get("pollingIntervalMillis", 2000)
                page_token = data.get("nextPageToken", None)
                # Update param for next call
                if page_token:
                    params["pageToken"] = page_token
                elif "pageToken" in params:
                    params.pop("pageToken", None)

                for item in items:
                    try:
                        msg_id = item.get("id")
                        # skip if we've already emitted
                        if not msg_id or msg_id in seen_message_ids:
                            continue

                        snippet = item.get("snippet", {})
                        author = item.get("authorDetails", {}).get("displayName", "unknown")
                        text = snippet.get("textMessageDetails", {}).get("messageText", "")
                        timestamp = snippet.get("publishedAt", "")

                        message = {
                            "message_id": msg_id,
                            "timestamp": timestamp,
                            "author": author,
                            "text": text,
                            "live_chat_id": live_chat_id
                        }

                        # yield message
                        yield message
                        seen_message_ids.add(msg_id)
                        yielded += 1

                        # optional local writing
                        if output_file:
                            try:
                                import json
                                with open(output_file, "a", encoding="utf-8") as fh:
                                    fh.write(json.dumps(message, ensure_ascii=False) + "\n")
                            except Exception as e:
                                logger.warning(f"Failed to write to output file: {e}")

                        if max_messages and yielded >= max_messages:
                            logger.info("Reached max_messages limit for poll_live_chat.")
                            return

                    except Exception as inner_e:
                        logger.exception(f"Error processing chat item: {inner_e}")

                # Sleep the polling interval provided by API (converted to seconds)
                sleep_sec = max(0.5, polling_millis / 1000.0)
                logger.debug(f"Polling successful; sleeping for {sleep_sec:.2f}s before next request.")
                # Wait, but wake early if stop_event set
                stop_time = time.time() + sleep_sec
                while time.time() < stop_time:
                    if stop_event.is_set():
                        logger.info("Stop event set during sleep; breaking poll loop.")
                        break
                    time.sleep(0.1)

            elif status in (403, 429):
                # Quota or rate-limited - we should back off strongly
                logger.error(f"YouTube API returned {status}. Response snippet: {resp.text[:400]}")
                # exponential backoff and then try again (unless stop requested)
                logger.info(f"Rate-limited or forbidden. Backing off for {backoff:.1f}s.")
                if stop_event.wait(backoff):
                    break
                backoff = min(backoff * BACKOFF_MULTIPLIER, MAX_BACKOFF_SEC)

            else:
                # Unexpected status — log and backoff/retry
                logger.warning(f"Unexpected YouTube status {status}: {resp.text[:300]}")
                if stop_event.wait(backoff):
                    break
                backoff = min(backoff * BACKOFF_MULTIPLIER, MAX_BACKOFF_SEC)

        except requests.RequestException as req_e:
            logger.exception(f"Network/Request exception while polling live chat: {req_e}")
            # Wait with backoff, break early if stop_event
            if stop_event.wait(backoff):
                break
            backoff = min(backoff * BACKOFF_MULTIPLIER, MAX_BACKOFF_SEC)
        except Exception as e:
            logger.exception(f"Unhandled exception in poll_live_chat: {e}")
            if stop_event.wait(backoff):
                break
            backoff = min(backoff * BACKOFF_MULTIPLIER, MAX_BACKOFF_SEC)

    logger.info("Exiting poll_live_chat generator (stop_event set).")
