"""Measure Kafka -> Spark Structured Streaming -> MongoDB with synthetic records.

rate      send at a fixed rate; report end-to-end latency p50/p95 and consumer lag
drain     fill the topics first, then let Spark catch up; report maximum throughput
recovery  kill Spark in the middle of a micro-batch, keep sending, restart it, then compare MongoDB
          with results computed independently from the input (lost, duplicated or wrong documents)

Every run uses its own topics and its own collections in ``climate_benchmark``. Latency is
"write of the micro-batch finished" minus "Kafka record timestamp". It is computed after the run from
the Spark checkpoint and the topic, so measuring adds no work to the pipeline.

    python -m processing.benchmarks.run_streaming_benchmark rate --rate 1000 --seconds 40
"""

from __future__ import annotations

import argparse
import bisect
import json
import os
import signal
import subprocess
import sys
import tempfile
import time
import uuid
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from pymongo import MongoClient

from processing.benchmarks.generate_synthetic_snapshot import TOPICS, generate_snapshot


ROOT_DIR = Path(__file__).resolve().parents[2]
DATABASE = "climate_benchmark"
THRESHOLD = 100.0
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("mode", choices=("rate", "drain", "recovery"))
    parser.add_argument("--rate", type=int, default=1000, help="records per second (rate, recovery)")
    parser.add_argument("--seconds", type=int, default=40, help="sending time (rate, recovery)")
    parser.add_argument("--records", type=int, default=120_000, help="backlog size (drain)")
    parser.add_argument("--batch-size", type=int, default=20_000, help="maxOffsetsPerTrigger (drain)")
    parser.add_argument("--outage-seconds", type=float, default=5, help="time Spark stays down (recovery)")
    parser.add_argument("--partitions", type=int, default=3)
    parser.add_argument("--master", default="local[6]")
    parser.add_argument(
        "--jvm-city-lookup",
        action="store_true",
        help="replace the Python city UDF by a Spark map (removes Python worker start-up on Windows)",
    )
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--mongodb-uri", default="mongodb://localhost:27017")
    parser.add_argument("--report-dir", default=str(ROOT_DIR / "logs" / "benchmarks"))
    parser.add_argument("--timeout-seconds", type=int, default=240, help="limit for each waiting phase")
    parser.add_argument("--keep-topics", action="store_true", help="needed when the broker runs on Windows")
    return parser.parse_args()


def percentile(ordered: list[float], fraction: float) -> float:
    return ordered[min(len(ordered) - 1, int(len(ordered) * fraction))]


class Pipeline:
    """One benchmark run: its topics, its Spark process and its collections."""

    def __init__(self, args: argparse.Namespace, work_dir: Path) -> None:
        self.args = args
        self.work_dir = work_dir
        self.prefix = f"bench-{uuid.uuid4().hex[:8]}"
        self.topics = [f"{self.prefix}.{topic}" for topic in TOPICS]
        self.admin = AdminClient({"bootstrap.servers": args.bootstrap_servers})
        self.producer = Producer(
            {
                "bootstrap.servers": args.bootstrap_servers,
                "acks": "all",
                "compression.type": "lz4",
                "linger.ms": 10,
                "queue.buffering.max.messages": 1_000_000,
            }
        )
        self.sent = 0
        self.delivery_errors: list[str] = []
        self.process: subprocess.Popen | None = None
        self.mongo = MongoClient(args.mongodb_uri, serverSelectionTimeoutMS=5000)
        self.mongo.admin.command("ping")
        self.collections = {name: f"{self.prefix}_{name}" for name in ("live", "history", "alerts")}
        for future in self.admin.create_topics(
            [NewTopic(topic, num_partitions=args.partitions, replication_factor=1) for topic in self.topics]
        ).values():
            future.result(30)

    def start_spark(self) -> None:
        command = [
            sys.executable, "-m", "processing.benchmarks.stream_consumer",
            "--bootstrap-servers", self.args.bootstrap_servers,
            "--topic-prefix", self.prefix,
            "--work-dir", str(self.work_dir),
            "--master", self.args.master,
        ]
        if self.args.mode == "drain":
            command += ["--max-offsets-per-trigger", str(self.args.batch_size)]
        if self.args.mode == "recovery":
            command.append("--alerts")
        if self.args.jvm_city_lookup:
            command.append("--jvm-city-lookup")
        environment = {
            **os.environ,
            "MONGODB_URI": self.args.mongodb_uri,
            "MONGODB_DATABASE": DATABASE,
            "MONGODB_LIVE_COLLECTION": self.collections["live"],
            "MONGODB_HISTORY_COLLECTION": self.collections["history"],
            "MONGODB_ALERTS_COLLECTION": self.collections["alerts"],
        }
        with (self.work_dir / "spark.log").open("ab") as log:
            self.process = subprocess.Popen(
                command, cwd=ROOT_DIR, env=environment, stdout=log, stderr=log,
                start_new_session=os.name != "nt",
            )

    def kill_spark(self) -> None:
        """Hard kill of the Python driver and its JVM, without a chance to clean up."""
        if self.process is None or self.process.poll() is not None:
            return
        if os.name == "nt":
            subprocess.run(["taskkill", "/PID", str(self.process.pid), "/T", "/F"], capture_output=True, check=True)
        else:
            os.killpg(self.process.pid, signal.SIGKILL)
        self.process.wait(30)

    def send(self, message: tuple[str, bytes, bytes]) -> None:
        topic, key, value = message
        self.producer.produce(f"{self.prefix}.{topic}", key=key, value=value, on_delivery=self._delivered)
        self.sent += 1

    def _delivered(self, error, _message) -> None:
        if error is not None:
            self.delivery_errors.append(str(error))

    def flush(self) -> None:
        if self.producer.flush(60) or self.delivery_errors:
            raise RuntimeError(f"Kafka delivery failed: {self.delivery_errors[:3]}")

    def events(self, query: str) -> list[dict]:
        path = self.work_dir / "batches.jsonl"
        if not path.exists():
            return []
        lines = path.read_text(encoding="utf-8").split("\n")[:-1]
        return [event for event in map(json.loads, lines) if event["query"] == query]

    def offsets(self, query: str, batch_id: int) -> dict[tuple[str, int], int]:
        """End offsets of a micro-batch, from Spark's write-ahead log."""
        path = self.work_dir / "checkpoint" / query / "offsets" / str(batch_id)
        by_topic = json.loads(path.read_text(encoding="utf-8").splitlines()[2])
        return {(topic, int(part)): end for topic, parts in by_topic.items() for part, end in parts.items()}

    def finished_batches(self, query: str) -> dict[int, float]:
        finished: dict[int, float] = {}
        for event in self.events(query):
            if event["event"] == "finish":
                finished.setdefault(event["batch_id"], event["ms"])
        return finished

    def wait_until_processed(self, *queries: str) -> None:
        deadline = time.monotonic() + self.args.timeout_seconds
        for query in queries:
            while True:
                finished = self.finished_batches(query)
                if finished and sum(self.offsets(query, max(finished)).values()) >= self.sent:
                    break
                if self.process.poll() is not None:
                    raise RuntimeError(f"Spark exited early:\n{self.log_tail()}")
                if time.monotonic() > deadline:
                    raise TimeoutError(f"{query} did not catch up:\n{self.log_tail()}")
                time.sleep(0.1)

    def log_tail(self) -> str:
        return (self.work_dir / "spark.log").read_text(encoding="utf-8", errors="replace")[-3000:]

    def kafka_timestamps(self) -> dict[tuple[str, int], list[int]]:
        """Record timestamps by partition; the list index is the offset."""
        consumer = Consumer({"bootstrap.servers": self.args.bootstrap_servers, "group.id": f"{self.prefix}-audit"})
        timestamps = {(topic, part): [] for topic in self.topics for part in range(self.args.partitions)}
        consumer.assign([TopicPartition(topic, part, 0) for topic, part in timestamps])
        remaining = self.sent
        deadline = time.monotonic() + self.args.timeout_seconds
        try:
            while remaining:
                if time.monotonic() > deadline:
                    raise TimeoutError(f"{remaining} records could not be read back from Kafka")
                for message in consumer.consume(5000, timeout=1):
                    if message.error():
                        raise RuntimeError(str(message.error()))
                    timestamps[(message.topic(), message.partition())].append(message.timestamp()[1])
                    remaining -= 1
        finally:
            consumer.close()
        return timestamps

    def close(self) -> None:
        self.kill_spark()
        for name in self.collections.values():
            self.mongo[DATABASE].drop_collection(name)
        self.mongo.close()
        if not self.args.keep_topics:
            for future in self.admin.delete_topics(self.topics).values():
                future.result(30)


def load_messages(count: int, work_dir: Path) -> list[tuple[str, bytes, bytes]]:
    path, _ = generate_snapshot(count, work_dir, datetime(2026, 1, 1, tzinfo=timezone.utc), 15)
    messages = []
    with path.open(encoding="utf-8") as lines:
        for line in lines:
            envelope = json.loads(line)
            value = envelope["value"]
            messages.append((envelope["kafka_topic"], value["city"].lower().encode(), json.dumps(value).encode()))
    path.unlink()
    return messages


def send_at_rate(pipeline: Pipeline, messages: list, rate: int, on_tick=lambda: None, resend_every: int = 0) -> None:
    started = time.perf_counter()
    for index, message in enumerate(messages):
        while time.perf_counter() - started < index / rate:
            on_tick()
            pipeline.producer.poll(0.001)
        pipeline.send(message)
        if resend_every and index % resend_every == 0:
            pipeline.send(message)
    pipeline.flush()


def latency_and_lag(pipeline: Pipeline, skip: dict[tuple[str, int], int]) -> dict:
    """End-to-end latency and lag of all records after the ``skip`` offsets (the warm-up)."""
    timestamps = pipeline.kafka_timestamps()
    latencies: list[float] = []
    completions: list[tuple[float, int]] = []
    batch_sizes = []
    previous = dict(skip)
    for batch_id, finished_ms in sorted(pipeline.finished_batches("observations").items()):
        size = 0
        for partition, end in pipeline.offsets("observations", batch_id).items():
            for sent_ms in timestamps[partition][previous.get(partition, 0):end]:
                latencies.append((finished_ms - sent_ms) / 1000)
                size += 1
            previous[partition] = max(end, previous.get(partition, 0))
        if size:
            completions.append((finished_ms, size))
            batch_sizes.append(size)
    sent = sorted(ms for partition, values in timestamps.items() for ms in values[skip.get(partition, 0):])
    if len(latencies) != len(sent):
        raise AssertionError(f"{len(latencies)} processed records but {len(sent)} sent")

    # Lag peaks right before a batch completes.
    lags, done = [], 0
    for finished_ms, size in completions:
        lags.append(bisect.bisect_right(sent, finished_ms) - done)
        done += size
    lag_when_sending_stopped = len(sent) - sum(size for ms, size in completions if ms <= sent[-1])
    latencies.sort()
    sending_seconds = (sent[-1] - sent[0]) / 1000
    return {
        "records": len(sent),
        "sent_per_second": round((len(sent) - 1) / sending_seconds, 1),
        "processed_per_second": round(len(sent) / ((completions[-1][0] - sent[0]) / 1000), 1),
        "latency_p50_seconds": round(percentile(latencies, 0.50), 2),
        "latency_p95_seconds": round(percentile(latencies, 0.95), 2),
        "latency_max_seconds": round(latencies[-1], 2),
        "lag_max_records": max(lags),
        "lag_when_sending_stopped": lag_when_sending_stopped,
        "drain_after_sending_seconds": round((completions[-1][0] - sent[-1]) / 1000, 2),
        "micro_batches": len(completions),
        "median_batch_records": sorted(batch_sizes)[len(batch_sizes) // 2],
    }


def warm_up(pipeline: Pipeline, messages: list, *queries: str) -> dict[tuple[str, int], int]:
    """Three separate micro-batches, so JVM and Python worker start-up is not measured."""
    third = len(messages) // 3
    for start in range(0, len(messages), third):
        for message in messages[start:start + third]:
            pipeline.send(message)
        pipeline.flush()
        pipeline.wait_until_processed(*queries)
    return pipeline.offsets("observations", max(pipeline.finished_batches("observations")))


def run_rate(pipeline: Pipeline) -> dict:
    args = pipeline.args
    warm_count = 1260
    messages = load_messages(warm_count + args.rate * args.seconds, pipeline.work_dir)
    pipeline.start_spark()
    skip = warm_up(pipeline, messages[:warm_count], "observations")
    send_at_rate(pipeline, messages[warm_count:], args.rate)
    pipeline.wait_until_processed("observations")
    result = latency_and_lag(pipeline, skip)
    result["documents_in_mongodb"] = pipeline.mongo[DATABASE][pipeline.collections["history"]].count_documents({})
    result["documents_expected"] = len(messages)
    return result


def run_drain(pipeline: Pipeline) -> dict:
    args = pipeline.args
    for message in load_messages(args.records, pipeline.work_dir):
        pipeline.send(message)
    pipeline.flush()
    pipeline.start_spark()
    pipeline.wait_until_processed("observations")
    finished = pipeline.finished_batches("observations")
    last = max(finished)
    if last < 2:
        raise ValueError("records must be at least three times batch-size")
    # The first batch carries all start-up cost, so count from the moment it finished.
    records = pipeline.sent - sum(pipeline.offsets("observations", 0).values())
    seconds = (finished[last] - finished[0]) / 1000
    return {
        "records_measured": records,
        "micro_batches_measured": last,
        "seconds": round(seconds, 2),
        "max_throughput_records_per_second": round(records / seconds, 1),
        "documents_in_mongodb": pipeline.mongo[DATABASE][pipeline.collections["history"]].count_documents({}),
        "documents_expected": args.records,
    }


def expected_results(messages: list) -> tuple[dict[str, float | None], dict[str, tuple[float, int]]]:
    """Recompute document ids and alert windows in plain Python, without Spark."""
    observations: dict[str, float | None] = {}
    windows: dict[str, list[float]] = defaultdict(list)
    for topic, key, raw in messages:
        value = json.loads(raw)
        event_time = datetime.fromisoformat(value["event_time"])
        station = key.decode()
        document_id = f"{station}|{event_time:%Y-%m-%dT%H:%M:%S}.000Z|{value['source']}"
        if topic.startswith("air_quality"):
            document_id += "|air_quality"
        observations[document_id] = value.get("aqi")
        if "aqi" in value:
            hour = EPOCH + timedelta(hours=(event_time - EPOCH) // timedelta(hours=1))
            for back in range(3):
                start = hour - timedelta(hours=back)
                windows[f"{station}|{value['source']}|{start:%Y-%m-%dT%H:%M:%SZ}"].append(value["aqi"])
    return observations, {name: (sum(aqi) / len(aqi), len(aqi)) for name, aqi in windows.items()}


def run_recovery(pipeline: Pipeline) -> dict:
    args = pipeline.args
    warm_count = 1260
    messages = load_messages(warm_count + args.rate * args.seconds, pipeline.work_dir)
    pipeline.start_spark()
    warm_up(pipeline, messages[:warm_count], "observations", "alerts")

    send_started = time.monotonic()
    live, history = (pipeline.mongo[DATABASE][pipeline.collections[name]] for name in ("live", "history"))
    crash: dict = {}
    killed_at = restarted_at = None
    last_check = 0.0

    def crash_and_restart() -> None:
        nonlocal killed_at, restarted_at, last_check
        now = time.monotonic()
        if killed_at is None:
            if now - send_started < args.seconds / 3 or now - last_check < 0.01:
                return
            last_check = now
            # A micro-batch writes "live" first and "history" second, so they differ only mid-write.
            if live.estimated_document_count() > history.estimated_document_count():
                pipeline.kill_spark()
                killed_at = time.monotonic()
                last_event = pipeline.events("observations")[-1]
                crash.update(
                    open_batch=last_event["batch_id"] if last_event["event"] == "start" else None,
                    live_documents=live.count_documents({}),
                    history_documents=history.count_documents({}),
                )
        elif restarted_at is None and now - killed_at >= args.outage_seconds:
            pipeline.start_spark()
            restarted_at = now

    send_at_rate(pipeline, messages[warm_count:], args.rate, crash_and_restart, resend_every=50)
    if restarted_at is None:
        raise RuntimeError("Sending ended before the crash and restart; increase --seconds")
    pipeline.wait_until_processed("observations", "alerts")

    expected, expected_windows = expected_results(messages)
    database = pipeline.mongo[DATABASE]
    started = [event["batch_id"] for event in pipeline.events("observations") if event["event"] == "start"]
    result = {
        "unique_records_sent": len(messages),
        "kafka_messages_including_resends": pipeline.sent,
        "at_the_kill": crash,
        "batches_run_again_after_restart": sorted({batch for batch in started if started.count(batch) > 1}),
    }
    for name in ("live", "history"):
        found = {doc["_id"]: doc["us_aqi"] for doc in database[pipeline.collections[name]].find({}, {"us_aqi": 1})}
        result[name] = {
            "documents": database[pipeline.collections[name]].count_documents({}),
            "missing": len(expected.keys() - found.keys()),
            "unexpected": len(found.keys() - expected.keys()),
            "wrong_aqi": sum(found[key] != expected[key] for key in found.keys() & expected.keys()),
        }
    alerts = {doc["_id"]: doc for doc in database[pipeline.collections["alerts"]].find()}
    should_be_active = {name for name, (mean, _) in expected_windows.items() if mean > THRESHOLD}
    active = {name for name, doc in alerts.items() if doc["status"] == "active"}
    result["alerts"] = {
        "windows_total": len(expected_windows),
        "expected_active": len(should_be_active),
        "active": len(active),
        "resolved": len(alerts) - len(active),
        "missing": len(should_be_active - active),
        "unexpected": len(active - should_be_active) + len(alerts.keys() - expected_windows.keys()),
        "wrong_mean_or_count": sum(
            abs(doc["aqi_avg"] - expected_windows[name][0]) > 1e-9 or doc["n"] != expected_windows[name][1]
            for name, doc in alerts.items()
            if name in expected_windows
        ),
    }
    checks = [result["live"], result["history"], result["alerts"]]
    # A kill that missed the write would prove nothing, so it does not count as a pass.
    interrupted = crash["open_batch"] is not None and crash["live_documents"] > crash["history_documents"]
    result["passed"] = interrupted and not any(
        check[field] for check in checks for field in check
        if field in ("missing", "unexpected", "wrong_aqi", "wrong_mean_or_count")
    )
    return result


def main() -> None:
    args = parse_args()
    if min(args.rate, args.seconds, args.records, args.batch_size, args.partitions) < 1:
        raise SystemExit("rate, seconds, records, batch-size and partitions must be positive")
    with tempfile.TemporaryDirectory(prefix="climate-bench-", ignore_cleanup_errors=True) as directory:
        pipeline = Pipeline(args, Path(directory))
        try:
            result = {"rate": run_rate, "drain": run_drain, "recovery": run_recovery}[args.mode](pipeline)
        finally:
            pipeline.close()
    used = {
        "rate": ("rate", "seconds"),
        "drain": ("records", "batch_size"),
        "recovery": ("rate", "seconds", "outage_seconds"),
    }[args.mode]
    report = {
        "mode": args.mode,
        "created_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "synthetic_data": True,
        "partitions_per_topic": args.partitions,
        "spark_master": args.master,
        "cpu_count": os.cpu_count(),
        "city_lookup": "spark_map" if args.jvm_city_lookup else "python_udf (production code)",
        **{name: getattr(args, name) for name in used},
        "result": result,
    }
    report_dir = Path(args.report_dir)
    report_dir.mkdir(parents=True, exist_ok=True)
    path = report_dir / f"streaming_{args.mode}_{pipeline.prefix}.json"
    path.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2))
    if result.get("passed") is False or result.get("documents_in_mongodb") != result.get("documents_expected"):
        raise SystemExit("Result does not match the input")


if __name__ == "__main__":
    main()
