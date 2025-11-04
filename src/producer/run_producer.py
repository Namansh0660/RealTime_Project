# """
# run_producer.py
# CLI for Phase-2: run single or multi YouTube live chat pollers (no Kafka).
# - Mode switch: single or multi
# - Threaded implementation for multi (recommended <= 8 streams)
# - Safe shutdown (Ctrl+C)
# - Console printing and optional file output for testing
# """

# import threading
# import argparse
# import signal
# import sys
# import time
# import json
# from loguru import logger
# from src.utils.config_loader import CONFIG
# from src.producer.youtube_api_client import get_live_chat_id, poll_live_chat

# # ----------------------------
# # Helper: Graceful stopper
# # ----------------------------
# class Stopper:
#     def __init__(self):
#         self._event = threading.Event()

#     def stop(self):
#         self._event.set()

#     def is_set(self):
#         return self._event.is_set()

#     def event(self):
#         return self._event

# # ----------------------------
# # Thread worker
# # ----------------------------
# def worker_poll(video_id: str, api_key: str, stopper: Stopper, output_file: str = None, max_messages: int = None):
#     """
#     Each thread runs this. It will:
#       1. fetch liveChatId for given video
#       2. start polling generator and print messages to console
#     """
#     thread_name = threading.current_thread().name
#     try:
#         logger.info(f"[{thread_name}] Starting worker for video_id={video_id}")
#         live_chat_id = get_live_chat_id(api_key=api_key, video_id=video_id)
#         if not live_chat_id:
#             logger.error(f"[{thread_name}] Could not obtain live chat id for video_id={video_id}. Exiting thread.")
#             return

#         # Poll generator; we pass the same stopper.event()
#         for message in poll_live_chat(api_key=api_key, live_chat_id=live_chat_id, stop_event=stopper.event(),
#                                       output_file=output_file, max_messages=max_messages):
#             # Format/normalize output for console
#             try:
#                 pretty = {
#                     "video_id": video_id,
#                     "message_id": message.get("message_id"),
#                     "timestamp": message.get("timestamp"),
#                     "author": message.get("author"),
#                     "text": message.get("text")
#                 }
#                 #print(json.dumps(pretty, ensure_ascii=False))

#                 # Initialize Kafka once (lazy singleton)
#                 global kafka_producer
#                 if 'kafka_producer' not in globals():
#                     try:
#                         from src.kafka.kafka_producer import KafkaMessageProducer
#                         topic_name = CONFIG.get("KAFKA_TOPIC", "youtube_live_chat_raw")
#                         kafka_producer = KafkaMessageProducer(topic_name)
#                     except Exception as e:
#                         logger.error(f"Kafka producer init failed: {e}")
#                         kafka_producer = None

#                 # Send to Kafka or fallback
#                 if kafka_producer:
#                     kafka_producer.publish_message(pretty)
#                 else:
#                     print(json.dumps(pretty, ensure_ascii=False))

#                 # small sleep to avoid console flooding in tests
#                 time.sleep(0.01)
#             except Exception as e:
#                 logger.exception(f"[{thread_name}] Failed to print/process message: {e}")

#     except Exception as e:
#         logger.exception(f"[{thread_name}] Unhandled exception in worker_poll: {e}")
#     finally:
#         logger.info(f"[{thread_name}] Worker for video {video_id} exiting.")


# # ----------------------------
# # Main runner
# # ----------------------------
# def run_single_mode(api_key: str, video_id: str, output_file: str = None, max_messages: int = None):
#     stopper = Stopper()

#     # Catch Ctrl+C
#     def _signal_handler(sig, frame):
#         logger.info("SIGINT received. Signaling worker to stop...")
#         stopper.stop()

#     signal.signal(signal.SIGINT, _signal_handler)

#     # Run in main thread for simplicity & easier debugging
#     worker_poll(video_id=video_id, api_key=api_key, stopper=stopper, output_file=output_file, max_messages=max_messages)
#     logger.info("Single mode run finished.")


# def run_multi_mode(api_key: str, video_ids: list, output_dir: str = None, max_messages: int = None):
#     """
#     Launches a thread per video id. output_dir if provided will be used to save separate files
#     for each stream: <output_dir>/<video_id>.jsonl
#     """
#     stopper = Stopper()
#     threads = []

#     # ctrl+c handler
#     def _signal_handler(sig, frame):
#         logger.info("SIGINT received. Signaling all threads to stop...")
#         stopper.stop()

#     signal.signal(signal.SIGINT, _signal_handler)

#     # Start threads
#     for vid in video_ids:
#         out_file = None
#         if output_dir:
#             # safe filename
#             safe_name = "".join(ch if ch.isalnum() else "_" for ch in vid)
#             out_file = f"{output_dir}/{safe_name}.jsonl"
#         t = threading.Thread(target=worker_poll, args=(vid, api_key, stopper, out_file, max_messages), daemon=True, name=f"YT-{vid}")
#         threads.append(t)
#         t.start()
#         time.sleep(0.2)  # stagger threads slightly

#     logger.info(f"Started {len(threads)} threads. Press Ctrl+C to stop.")
#     # wait until threads finish or stopper set
#     try:
#         while any(t.is_alive() for t in threads):
#             time.sleep(0.5)
#             if stopper.is_set():
#                 break
#     except KeyboardInterrupt:
#         logger.info("KeyboardInterrupt caught in main; signaling threads to stop.")
#         stopper.stop()

#     # Give threads a moment to finish cleanly
#     for t in threads:
#         t.join(timeout=5.0)

#     logger.info("Multi mode run finished.")


# def parse_args():
#     parser = argparse.ArgumentParser(description="YouTube Live Chat Poller (Phase 2)")
#     parser.add_argument("--mode", choices=["single", "multi"], default="single", help="Run mode: single or multi")
#     parser.add_argument("--video_id", type=str, help="Single YouTube live video id (for single mode)")
#     parser.add_argument("--video_ids", nargs="+", help="Space-separated list of video ids (for multi mode)")
#     parser.add_argument("--out", type=str, help="Optional output directory (multi) or file (single) to save jsonl messages")
#     parser.add_argument("--max_messages", type=int, help="Optional: stop after N messages (per stream), useful for tests")
#     return parser.parse_args()


# def main():
#     args = parse_args()
#     api_key = CONFIG.get("YOUTUBE_API_KEY")
#     if not api_key:
#         logger.error("YouTube API key not found in CONFIG. Please set config/.env YOUTUBE_API_KEY.")
#         sys.exit(1)

#     if args.mode == "single":
#         if not args.video_id:
#             logger.error("Single mode requires --video_id argument.")
#             sys.exit(1)
#         logger.info("Running in SINGLE mode.")
#         run_single_mode(api_key=api_key, video_id=args.video_id, output_file=args.out, max_messages=args.max_messages)

#     else:
#         if not args.video_ids:
#             logger.error("Multi mode requires --video_ids argument (space separated).")
#             sys.exit(1)
#         # safety cap
#         if len(args.video_ids) > 10:
#             logger.warning("You provided more than 10 video ids; recommend <= 8 for testing.")
#         logger.info("Running in MULTI-threaded mode.")
#         run_multi_mode(api_key=api_key, video_ids=args.video_ids, output_dir=args.out, max_messages=args.max_messages)


# if __name__ == "__main__":
#     main()

# src/producer/run_producer.py
import argparse
import os
import sys
import threading
import time
import json
import signal
from loguru import logger
from src.utils.config_loader import CONFIG
from src.producer.youtube_api_client import get_live_chat_id, poll_live_chat

KAFKA_TOPIC = CONFIG.get("CHAT_ENRICHED_TOPIC", "chat_enriched")
KAFKA_ENABLED = True  # we will attempt to use kafka; fallback handled in producer wrapper

# Lazy singleton holder
_kafka_producer_singleton = None
_kafka_producer_lock = threading.Lock()

def get_kafka_producer():
    global _kafka_producer_singleton
    if _kafka_producer_singleton is None:
        with _kafka_producer_lock:
            if _kafka_producer_singleton is None:
                try:
                    from src.kafka.kafka_producer import KafkaMessageProducer
                    # bootstrap from env if set (expects host:port e.g. localhost:29092)
                    kafka_bootstrap = CONFIG.get("KAFKA_BROKER")
                    topic_name = CONFIG.get("CHAT_ENRICHED_TOPIC", KAFKA_TOPIC)
                    _kafka_producer_singleton = KafkaMessageProducer(topic_name, bootstrap_servers=kafka_bootstrap)
                except Exception as e:
                    logger.error(f"Failed to initialize Kafka producer wrapper: {e}")
                    _kafka_producer_singleton = None
    return _kafka_producer_singleton

class Stopper:
    def __init__(self):
        self._event = threading.Event()
    def stop(self):
        self._event.set()
    def is_set(self):
        return self._event.is_set()
    def event(self):
        return self._event

def worker_poll(video_id: str, api_key: str, stopper: Stopper, output_file: str = None, max_messages: int = None):
    thread_name = threading.current_thread().name
    try:
        logger.info(f"[{thread_name}] Starting worker for video_id={video_id}")
        live_chat_id = get_live_chat_id(api_key=api_key, video_id=video_id)
        if not live_chat_id:
            logger.error(f"[{thread_name}] Could not obtain live chat id for video_id={video_id}. Exiting thread.")
            return

        produced = 0
        # Poll generator; we pass the same stopper.event()
        for message in poll_live_chat(api_key=api_key, live_chat_id=live_chat_id, stop_event=stopper.event(),
                                      output_file=output_file, max_messages=max_messages):
            pretty = {
                "_id": message.get("message_id"),
                "timestamp": message.get("timestamp"),
                "author": message.get("author"),
                "text": message.get("text"),
                "video_id": video_id
            }

            # Try Kafka (lazy), fallback to console/file
            kafka_producer = get_kafka_producer()
            sent = False
            try:
                if kafka_producer:
                    sent = kafka_producer.publish_message(pretty)
                else:
                    sent = False
            except Exception as e:
                logger.exception(f"[{thread_name}] Kafka publish failed: {e}")
                sent = False

            if not sent:
                # fallback: console and file if provided
                line = json.dumps(pretty, ensure_ascii=False)
                print(line)
                if output_file:
                    try:
                        with open(output_file, "a", encoding="utf-8") as fh:
                            fh.write(line + "\n")
                    except Exception as e:
                        logger.warning(f"[{thread_name}] Failed to write to output file: {e}")

            produced += 1
            if max_messages and produced >= max_messages:
                logger.info(f"[{thread_name}] Reached max_messages ({max_messages}). Stopping worker.")
                break

            # small throttle to avoid busy-loop
            time.sleep(0.005)

    except Exception as e:
        logger.exception(f"[{thread_name}] Unhandled exception in worker_poll: {e}")
    finally:
        logger.info(f"[{thread_name}] Worker for video {video_id} exiting.")

def run_single_mode(api_key: str, video_id: str, output_file: str = None, max_messages: int = None):
    stopper = Stopper()

    def _signal_handler(sig, frame):
        logger.info("SIGINT received. Signaling worker to stop...")
        stopper.stop()

    signal.signal(signal.SIGINT, _signal_handler)

    worker_poll(video_id=video_id, api_key=api_key, stopper=stopper, output_file=output_file, max_messages=max_messages)
    # flush kafka if used
    kp = get_kafka_producer()
    if kp:
        kp.flush()
        kp.close()
    logger.info("Single mode run finished.")

def run_multi_mode(api_key: str, video_ids: list, output_dir: str = None, max_messages: int = None):
    stopper = Stopper()
    threads = []

    def _signal_handler(sig, frame):
        logger.info("SIGINT received. Signaling all threads to stop...")
        stopper.stop()

    signal.signal(signal.SIGINT, _signal_handler)

    for vid in video_ids:
        out_file = None
        if output_dir:
            safe_name = "".join(ch if ch.isalnum() else "_" for ch in vid)
            out_file = os.path.join(output_dir, f"{safe_name}.jsonl")
        t = threading.Thread(target=worker_poll, args=(vid, api_key, stopper, out_file, max_messages), daemon=True, name=f"YT-{vid}")
        threads.append(t)
        t.start()
        time.sleep(0.2)

    logger.info(f"Started {len(threads)} threads. Press Ctrl+C to stop.")

    try:
        while any(t.is_alive() for t in threads):
            time.sleep(0.5)
            # if stop requested, break to join
            if stopper.is_set():
                break
    except KeyboardInterrupt:
        logger.info("KeyboardInterrupt in main; signaling threads to stop.")
        stopper.stop()

    # give threads a moment
    for t in threads:
        t.join(timeout=5.0)

    kp = get_kafka_producer()
    if kp:
        kp.flush()
        kp.close()

    logger.info("Multi mode run finished.")

def parse_args():
    parser = argparse.ArgumentParser(description="YouTube Live Chat Poller (phase2 -> kafka)")
    parser.add_argument("--mode", choices=["single", "multi"], default="single")
    parser.add_argument("--video_id", type=str, help="Single YouTube live video id")
    parser.add_argument("--video_ids", nargs="+", help="Multiple video ids (space separated)")
    parser.add_argument("--out", type=str, help="Optional output dir/file for fallback logging")
    parser.add_argument("--max_messages", type=int, help="Stop after N messages (per stream)")
    return parser.parse_args()

def main():
    args = parse_args()
    api_key = CONFIG.get("YOUTUBE_API_KEY")
    if not api_key:
        logger.error("YouTube API key not set in config/.env")
        sys.exit(1)

    if args.mode == "single":
        if not args.video_id:
            logger.error("Single mode requires --video_id")
            sys.exit(1)
        run_single_mode(api_key=api_key, video_id=args.video_id, output_file=args.out, max_messages=args.max_messages)
    else:
        if args.video_ids is None:
            logger.error("Multi mode requires --video_ids list")
            sys.exit(1)
        if len(args.video_ids) > 10:
            logger.warning("More than 10 ids provided; recommend <=8")
        run_multi_mode(api_key=api_key, video_ids=args.video_ids, output_dir=args.out, max_messages=args.max_messages)

if __name__ == "__main__":
    main()
