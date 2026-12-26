"""Producteur Kafka alimenté en direct par Bluesky Jetstream.

Jetstream diffuse en JSON (WebSocket) tous les posts publics du réseau Bluesky.
Le filtrage serveur ne gère que les "collections", les comptes (DID) et le type
d'événement : la langue et les mots-clés sont donc filtrés ICI, côté client.
"""
import asyncio
import hashlib
import json
import os
import re
import sys
import time
from collections import deque

# Les posts contiennent des emojis : évite un plantage si la console n'est pas en UTF-8
sys.stdout.reconfigure(encoding="utf-8", errors="replace")

import websockets
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.getenv("TOPIC", "bluesky")
JETSTREAM = os.getenv("JETSTREAM_URL", "wss://jetstream.us-east.bsky.network")
LANG = os.getenv("LANG_FILTER", "en")
KEYWORDS = [k.strip().lower() for k in os.getenv(
    "KEYWORDS",
    "election,vote,voting,ballot,trump,harris,biden,congress,senate,"
    "democrat,republican,president,campaign").split(",") if k.strip()]
MAX_PER_SEC = float(os.getenv("MAX_PER_SEC", "1"))   # DeBERTa sur CPU : environ 1 post par seconde
MAX_MESSAGES = int(os.getenv("MAX_MESSAGES", "0"))   # 0 = sans limite

URI = (f"{JETSTREAM}/xrpc/network.bsky.jetstream.subscribeEvents"
       "?collections=app.bsky.feed.post&kinds=commit")
PATTERN = re.compile(r"\b(" + "|".join(re.escape(k) for k in KEYWORDS) + r")\b",
                     re.IGNORECASE)


def connect_kafka():
    for attempt in range(30):
        try:
            return KafkaProducer(
                bootstrap_servers=BOOTSTRAP,
                key_serializer=lambda k: k.encode("utf-8"),
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            )
        except NoBrokersAvailable:
            print(f"Kafka pas prêt ({attempt + 1}/30), nouvel essai dans 2 s...")
            time.sleep(2)
    raise SystemExit("Impossible de se connecter à Kafka.")


async def run():
    producer = connect_kafka()
    seen = deque(maxlen=20000)      
    seen_set = set()
    last_seq = None
    sent = 0
    window_start, window_count = time.time(), 0
    print(f"Jetstream -> Kafka '{TOPIC}' | langue={LANG} | mots-clés={KEYWORDS} "
          f"| max {MAX_PER_SEC}/s")

    while True:
        url = URI + (f"&cursor={last_seq}" if last_seq else "")
        try:
            async with websockets.connect(url, subprotocols=["xrpc.v1.json"],
                                          open_timeout=15) as ws:
                print("Connecté à Jetstream.")
                async for frame in ws:
                    payload = json.loads(frame).get("payload", {})
                    seq = payload.get("seq")
                    if seq:
                        last_seq = seq
                    if payload.get("operation") != "create":
                        continue
                    if payload.get("collection") != "app.bsky.feed.post":
                        continue
                    record = payload.get("record") or {}
                    if LANG and LANG not in (record.get("langs") or []):
                        continue
                    text = record.get("text") or ""
                    match = PATTERN.search(text)
                    if not match:
                        continue

                    uri = f"at://{payload['did']}/app.bsky.feed.post/{payload['rkey']}"
                    if uri in seen_set:
                        continue
                    # limitation de débit (1 s glissante, simple)
                    now = time.time()
                    if now - window_start >= 1:
                        window_start, window_count = now, 0
                    if window_count >= MAX_PER_SEC:
                        continue
                    window_count += 1

                    if len(seen) == seen.maxlen:
                        seen_set.discard(seen[0])
                    seen.append(uri)
                    seen_set.add(uri)

                    keyword = match.group(1).lower()
                    message = {
                        "uri": uri,
                        # on ne garde pas l'identifiant du compte en clair
                        "author": hashlib.sha256(payload["did"].encode()).hexdigest()[:12],
                        "keyword": keyword,
                        "text": text,
                        "created_at": record.get("createdAt"),
                        "seq": seq,
                        "sent_at": now,
                    }
                    producer.send(TOPIC, key=keyword, value=message)
                    sent += 1
                    print(f"[{sent}] {keyword:<10} {text[:80]!r}")
                    if MAX_MESSAGES and sent >= MAX_MESSAGES:
                        producer.flush()
                        print("Limite atteinte, arrêt.")
                        return
        except (websockets.ConnectionClosed, OSError, asyncio.TimeoutError) as exc:
            print(f"Connexion perdue ({exc!r}), reprise dans 3 s depuis seq={last_seq}")
            await asyncio.sleep(3)


if __name__ == "__main__":
    try:
        asyncio.run(run())
    except KeyboardInterrupt:
        print("Arrêt demandé.")
