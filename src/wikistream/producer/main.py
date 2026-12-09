"""Wikimedia EventStreams -> Kafka (Redpanda) producer.

    python -m wikistream.producer.main

Delivery guarantee: at-least-once into Kafka.
  * The Last-Event-ID is saved only after producer.flush() confirms every earlier event
    is in Kafka. After a crash we resume from that ID, so nothing is lost.
  * Events sent after the last save may be sent twice on restart. That's fine: silver
    deduplicates on the event's unique meta.id.
"""

from __future__ import annotations

import json
import logging
import time
from pathlib import Path

import requests

from ..config import repo_path, settings
from .sse import iter_sse

log = logging.getLogger("wikistream.producer")


class ResumeFromCheckpoint(Exception):
    """Some deliveries failed: reconnect from the last saved ID and resend (silver dedups)."""


def load_last_event_id(path: Path) -> str | None:
    try:
        value = path.read_text(encoding="utf-8").strip()
    except FileNotFoundError:
        return None
    return value or None


def save_last_event_id(path: Path, event_id: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(event_id, encoding="utf-8")
    tmp.replace(path)  # atomic: a crash mid-write never leaves a half-written ID


def should_forward(event: dict, wikis: set[str]) -> bool:
    if event.get("meta", {}).get("domain") == "canary":  # Wikimedia's synthetic health-check events
        return False
    return not wikis or event.get("wiki") in wikis


def message_key(event: dict) -> bytes:
    # Same page -> same partition, so edits to one article stay in order.
    return f"{event.get('wiki', '')}:{event.get('title', '')}".encode()


class Stats:
    def __init__(self) -> None:
        self.sent = 0
        self.failed = 0
        self.skipped = 0
        self.started = time.monotonic()

    def on_delivery(self, err, _msg) -> None:
        if err is not None:
            self.failed += 1
            log.error("Delivery failed: %s", err)

    def rate(self) -> float:
        return self.sent / max(time.monotonic() - self.started, 1e-6)


def run() -> None:
    from confluent_kafka import Producer

    cfg = settings()
    pcfg, kcfg = cfg["producer"], cfg["kafka"]
    state_file = repo_path(pcfg["state_file"])
    wikis = set(pcfg.get("wikis") or [])

    producer = Producer({
        "bootstrap.servers": kcfg["bootstrap_servers"],
        "enable.idempotence": True,   # no duplicates from producer retries
        "acks": "all",
        "compression.type": "lz4",
        "linger.ms": 50,
        "queue.buffering.max.messages": 500_000,  # local buffer if the broker is briefly down
    })
    stats = Stats()
    last_id = load_last_event_id(state_file)
    if last_id:
        log.info("Resuming from saved Last-Event-ID")
    backoff = 1

    try:
        while True:
            headers = {"User-Agent": pcfg["user_agent"], "Accept": "text/event-stream"}
            if last_id:
                headers["Last-Event-ID"] = last_id
            try:
                with requests.get(pcfg["url"], headers=headers, stream=True, timeout=(10, 60)) as resp:
                    resp.raise_for_status()
                    backoff = 1
                    log.info("Connected to %s", pcfg["url"])
                    pending_id: str | None = None
                    last_checkpoint = time.monotonic()
                    failed_before = stats.failed

                    for sse in iter_sse(resp.iter_lines(decode_unicode=True)):
                        if sse.event != "message" or not sse.data:
                            continue
                        try:
                            event = json.loads(sse.data)
                        except json.JSONDecodeError:
                            stats.skipped += 1
                            continue
                        if should_forward(event, wikis):
                            producer.produce(
                                kcfg["topic"], key=message_key(event), value=sse.data.encode("utf-8"),
                                on_delivery=stats.on_delivery,
                            )
                            stats.sent += 1
                        producer.poll(0)
                        if sse.id:
                            pending_id = sse.id

                        if time.monotonic() - last_checkpoint >= pcfg["checkpoint_every_s"]:
                            remaining = producer.flush(30)
                            if stats.failed > failed_before:
                                raise ResumeFromCheckpoint(f"{stats.failed - failed_before} deliveries failed")
                            if remaining == 0 and pending_id:
                                save_last_event_id(state_file, pending_id)
                                last_id = pending_id
                            log.info("sent=%d failed=%d skipped=%d rate=%.0f/s queued=%d",
                                     stats.sent, stats.failed, stats.skipped, stats.rate(), remaining)
                            last_checkpoint = time.monotonic()
            except (requests.RequestException, ValueError, ResumeFromCheckpoint) as exc:
                log.warning("Stream error (%s: %s); reconnecting in %ds", type(exc).__name__, exc, backoff)
                time.sleep(backoff)
                backoff = min(backoff * 2, 60)
    except KeyboardInterrupt:
        log.info("Stopping...")
    finally:
        remaining = producer.flush(30)
        log.info("Final flush: %d messages not delivered", remaining)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(message)s", datefmt="%H:%M:%S")
    run()
