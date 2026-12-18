import argparse
import time

import pandas as pd
from kafka import KafkaProducer

LABEL_COL = "Diabetes_binary"


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--file", default="data/online.csv")
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--delay", type=float, default=0.1)
    p.add_argument("--limit", type=int, default=0)
    p.add_argument("--dry-run", action="store_true")
    return p.parse_args()


def main():
    args = parse_args()

    df = pd.read_csv(args.file)
    if args.limit > 0:
        df = df.head(args.limit)

    ids = df["id"].tolist()
    features = df.drop(columns=[LABEL_COL])
    labels = df[["id", LABEL_COL]].rename(columns={LABEL_COL: "label"})

    feature_messages = features.to_json(orient="records", lines=True).splitlines()
    label_messages = labels.to_json(orient="records", lines=True).splitlines()

    if args.dry_run:
        for f, l in list(zip(feature_messages, label_messages))[:3]:
            print("health_data        ->", f)
            print("health_data_labels ->", l)
        return

    producer = KafkaProducer(bootstrap_servers=args.bootstrap, security_protocol="PLAINTEXT")
    total = len(feature_messages)

    for i, (record_id, f, l) in enumerate(zip(ids, feature_messages, label_messages), start=1):
        key = str(record_id).encode("utf-8")
        producer.send("health_data", key=key, value=f.encode("utf-8"))
        producer.send("health_data_labels", key=key, value=l.encode("utf-8"))
        if i % 100 == 0:
            print(f"sent {i}/{total}")
        time.sleep(args.delay)

    producer.flush()
    print(f"done: {total} records")


if __name__ == "__main__":
    main()
