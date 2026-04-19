"""
04_streaming.py
Simulated live order tracking system for the Food Delivery Pipeline.
Uses threading, queues, and pure Python — no external Kafka library.

Components:
  - KafkaPartition / KafkaTopic / ConsumerGroup (3 partitions)
  - Order State Machine (ORDER_PLACED -> ... -> DELIVERED or CANCELLED)
  - Producer Thread (500 events)
  - Consumer Thread (state tracking, timing analytics)
  - Structured Streaming Simulation (micro-batch from orders.csv)
"""

import os
import json
import time
import random
import threading
import logging
from datetime import datetime
from collections import defaultdict
import pandas as pd

os.makedirs("logs", exist_ok=True)
os.makedirs("reports", exist_ok=True)

logging.basicConfig(
    filename="logs/pipeline.log",
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
logger = logging.getLogger(__name__)

random.seed(42)

NORMAL_FLOW = [
    "ORDER_PLACED",
    "RESTAURANT_ACCEPTED",
    "RIDER_ASSIGNED",
    "PICKED_UP",
    "DELIVERED",
]
CANCEL_FLOW = ["ORDER_PLACED", "CANCELLED"]


# SIMULATED KAFKA BROKER
class KafkaPartition:
    """Simulates a Kafka partition with offset management."""

    def __init__(self, partition_id: int):
        self.partition_id = partition_id
        self.log = []
        self.current_offset = 0

    def append(self, message: dict):
        message["_offset"] = self.current_offset
        message["_partition"] = self.partition_id
        message["_timestamp"] = datetime.now().isoformat()
        self.log.append(message)
        self.current_offset += 1
        return self.current_offset - 1

    def read_from(self, offset: int, max_records: int = 100):
        return self.log[offset: offset + max_records]


class KafkaTopic:
    """Simulates a Kafka topic with multiple partitions."""

    def __init__(self, name: str, num_partitions: int = 3):
        self.name = name
        self.partitions = [KafkaPartition(i) for i in range(num_partitions)]
        self.consumer_offsets = defaultdict(lambda: [0] * num_partitions)

    def produce(self, message: dict, key: str = None):
        """Route to partition by key hash (consistent hashing)."""
        if key:
            partition_id = hash(key) % len(self.partitions)
        else:
            partition_id = random.randint(0, len(self.partitions) - 1)
        offset = self.partitions[partition_id].append(message)
        return partition_id, offset

    def consume(self, consumer_group: str, max_records: int = 50):
        """Read uncommitted messages for consumer group."""
        messages = []
        for pid, partition in enumerate(self.partitions):
            current_offset = self.consumer_offsets[consumer_group][pid]
            new_msgs = partition.read_from(current_offset, max_records)
            messages.extend(new_msgs)
            self.consumer_offsets[consumer_group][pid] += len(new_msgs)
        return messages

    def stats(self):
        total = sum(len(p.log) for p in self.partitions)
        return {
            "topic": self.name,
            "partitions": len(self.partitions),
            "total_messages": total,
            "partition_distribution": [len(p.log) for p in self.partitions],
        }


# PRODUCER THREAD
CITIES = ["Mumbai", "Delhi", "Bangalore", "Hyderabad", "Chennai", "Pune", "Kolkata"]

class ProducerThread(threading.Thread):
    """Emit 500 synthetic order events with state transitions."""

    def __init__(self, topic: KafkaTopic, total_events: int = 500):
        super().__init__(daemon=True)
        self.topic = topic
        self.total_events = total_events
        self.produced = 0

    def run(self):
        logger.info(f"Producer: starting {self.total_events} events...")
        num_orders = self.total_events // 5 + 20
        order_flows = {}
        for i in range(1, num_orders + 1):
            oid = f"STREAM_ORD{i:05d}"
            if random.random() < 0.15:
                order_flows[oid] = list(CANCEL_FLOW)
            else:
                order_flows[oid] = list(NORMAL_FLOW)

        events_emitted = 0
        while events_emitted < self.total_events:
            for oid, flow in order_flows.items():
                if not flow:
                    continue
                if events_emitted >= self.total_events:
                    break
                event_type = flow.pop(0)
                event = {
                    "order_id": oid,
                    "event_type": event_type,
                    "restaurant_id": f"RST{random.randint(1, 300):05d}",
                    "rider_id": f"RDR{random.randint(1, 200):04d}",
                    "city": random.choice(CITIES),
                    "timestamp": datetime.now().isoformat(),
                }
                self.topic.produce(event, key=oid)
                events_emitted += 1
                self.produced += 1
                time.sleep(0.01)

        logger.info(f"Producer: {self.produced} events produced.")


# CONSUMER THREAD
class ConsumerThread(threading.Thread):
    """Consume events, track order states and timing analytics."""

    def __init__(self, topic: KafkaTopic, consumer_group: str = "tracker-group"):
        super().__init__(daemon=True)
        self.topic = topic
        self.consumer_group = consumer_group
        self.order_states = {}
        self.state_counts = defaultdict(int)
        self.order_timestamps = {}
        self.prep_times = []
        self.transit_times = []
        self.cancelled_count = 0
        self.consumed = 0

    def run(self):
        logger.info(f"Consumer '{self.consumer_group}' started...")
        empty_polls = 0
        while empty_polls < 20:
            messages = self.topic.consume(self.consumer_group, max_records=100)
            if not messages:
                empty_polls += 1
                time.sleep(0.05)
                continue
            empty_polls = 0
            for msg in messages:
                self._process(msg)
                self.consumed += 1
            time.sleep(0.02)

        logger.info(f"Consumer: {self.consumed} events consumed.")

    def _process(self, msg):
        oid = msg["order_id"]
        event_type = msg["event_type"]
        ts = msg["timestamp"]

        self.order_states[oid] = event_type
        self.state_counts[event_type] += 1

        if oid not in self.order_timestamps:
            self.order_timestamps[oid] = {}
        self.order_timestamps[oid][event_type] = ts

        if event_type == "CANCELLED":
            self.cancelled_count += 1

        if event_type == "PICKED_UP" and "RESTAURANT_ACCEPTED" in self.order_timestamps.get(oid, {}):
            t1 = datetime.fromisoformat(self.order_timestamps[oid]["RESTAURANT_ACCEPTED"])
            t2 = datetime.fromisoformat(ts)
            self.prep_times.append((t2 - t1).total_seconds() / 60.0)

        if event_type == "DELIVERED" and "PICKED_UP" in self.order_timestamps.get(oid, {}):
            t1 = datetime.fromisoformat(self.order_timestamps[oid]["PICKED_UP"])
            t2 = datetime.fromisoformat(ts)
            self.transit_times.append((t2 - t1).total_seconds() / 60.0)

    def get_report(self):
        final_state_counts = defaultdict(int)
        for oid, state in self.order_states.items():
            final_state_counts[state] += 1

        avg_prep = round(sum(self.prep_times) / len(self.prep_times), 4) if self.prep_times else 0
        avg_transit = round(sum(self.transit_times) / len(self.transit_times), 4) if self.transit_times else 0

        return {
            "total_consumed": self.consumed,
            "final_state_counts": dict(final_state_counts),
            "avg_prep_time_mins": avg_prep,
            "avg_transit_time_mins": avg_transit,
            "cancelled_count": self.cancelled_count,
        }


# STRUCTURED STREAMING SIMULATION
def structured_streaming_simulation():
    """Load orders.csv in micro-batches of 1000, compute running stats."""
    logger.info("Structured streaming simulation started...")
    print("\n    Micro-batch streaming from data/raw/orders.csv:")

    running_revenue = 0
    batch_num = 0

    for chunk in pd.read_csv("data/raw/orders.csv", chunksize=1000):
        batch_num += 1
        batch_revenue = chunk["total_amount"].sum()
        batch_cancellations = (chunk["status"] == "Cancelled").sum()
        running_revenue += batch_revenue
        print(f"      Batch {batch_num:3d} | Revenue: Rs{batch_revenue:>10,.2f} | "
              f"Cancellations: {batch_cancellations:3d} | Running Total: Rs{running_revenue:>12,.2f}")

    logger.info(f"Structured streaming: {batch_num} batches, total revenue Rs{running_revenue:,.2f}")
    return batch_num, running_revenue


if __name__ == "__main__":
    os.chdir(os.path.dirname(os.path.abspath(__file__)))

    print("\n" + "=" * 55)
    print("   FOOD DELIVERY STREAMING ENGINE")
    print("=" * 55)

    print("\n[1/3] Setting up Kafka topic (order_events, 3 partitions)...")
    topic = KafkaTopic("order_events", num_partitions=3)

    print("[2/3] Running Producer + Consumer threads (500 events)...")
    producer = ProducerThread(topic, total_events=500)
    consumer = ConsumerThread(topic, consumer_group="tracker-group")

    producer.start()
    consumer.start()

    producer.join(timeout=30)
    time.sleep(1)
    consumer.join(timeout=10)

    topic_stats = topic.stats()
    consumer_report = consumer.get_report()

    print(f"    Producer: {producer.produced} events sent")
    print(f"    Partition distribution: {topic_stats['partition_distribution']}")
    print(f"    Consumer: {consumer_report['total_consumed']} events consumed")
    print(f"    Final states: {consumer_report['final_state_counts']}")
    print(f"    Avg prep time: {consumer_report['avg_prep_time_mins']:.4f} mins")
    print(f"    Avg transit time: {consumer_report['avg_transit_time_mins']:.4f} mins")
    print(f"    Cancelled orders: {consumer_report['cancelled_count']}")

    print("\n[3/3] Running structured streaming simulation...")
    batch_count, total_rev = structured_streaming_simulation()

    streaming_report = {
        "total_events_produced": producer.produced,
        "total_events_consumed": consumer_report["total_consumed"],
        "final_state_counts": consumer_report["final_state_counts"],
        "avg_prep_time_mins": consumer_report["avg_prep_time_mins"],
        "avg_transit_time_mins": consumer_report["avg_transit_time_mins"],
        "cancelled_count": consumer_report["cancelled_count"],
        "topic_stats": topic_stats,
        "structured_streaming": {
            "batches": batch_count,
            "total_revenue": round(total_rev, 2),
        },
        "generated_at": datetime.now().isoformat(),
    }

    with open("reports/streaming_report.json", "w") as f:
        json.dump(streaming_report, f, indent=2)

    print("\nStreaming simulation complete!")
    print("   Report -> reports/streaming_report.json")
