"""Jaeger spans per transfer for each saga version (a qualitative metric: how much work tracing sees).

Needs a running stack with profile apps (Jaeger is part of it). Variables: GW (http://localhost:8088), KC_BASE
(http://localhost:8180), JAEGER (http://localhost:16686), PROJECT (compose project for reading logs), N (transfers per version).
The fraud velocity rule must be lifted (FRAUD_VELOCITY_MAX_COUNT=1000000000): otherwise after 10 transfers of client1
within 10 min the next ones go to manual review and the trace stops.
The stack must trace EVERY request: the default share is 10 %, so start it with TRACING_SAMPLING_PROBABILITY=1.0, e.g.
TRACING_SAMPLING_PROBABILITY=1.0 FRAUD_VELOCITY_MAX_COUNT=1000000000 docker compose --profile apps up -d
python saga-comparison/spans.py  ->  results/spans.csv (one row per transfer; VERSIONS=v3 OUT=... for single versions) and a console summary
"""
import csv
import json
import os
import re
import statistics
import subprocess
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

import devenv

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
GW = os.environ.get("GW", "http://localhost:8088")
KC = os.environ.get("KC_BASE", "http://localhost:8180") + "/realms/bank/protocol/openid-connect/token"
JAEGER = os.environ.get("JAEGER", "http://localhost:16686")
PROJECT = os.environ.get("PROJECT", "bank")
TRANSFERS = int(os.environ.get("N", "5"))
VERSIONS = os.environ.get("VERSIONS", "v1,v2,v3").split(",")
OUT = os.environ.get("OUT", "spans.csv")
U1, U2 = "11111111-1111-1111-1111-111111111111", "22222222-2222-2222-2222-222222222222"
TERMINAL = {"COMPLETED", "REJECTED", "FAILED", "ACTION_REQUIRED", "MANUAL_REVIEW"}


def token(user):
    form = urllib.parse.urlencode({"grant_type": "password", "client_id": "bank-cli", "client_secret": devenv.CLI_CLIENT_SECRET,
                                   "username": user, "password": devenv.password(user)}).encode()
    return json.load(urllib.request.urlopen(urllib.request.Request(KC, data=form)))["access_token"]


def http(method, path, tok, body=None, headers=None):
    req = urllib.request.Request(GW + path, method=method, data=json.dumps(body).encode() if body is not None else None,
                                 headers={"Authorization": "Bearer " + tok, "Content-Type": "application/json", **(headers or {})})
    with urllib.request.urlopen(req) as response:
        raw = response.read().decode()
        return json.loads(raw) if raw else None


def trace_id(transfer):
    logs = subprocess.run(["docker", "compose", "-p", PROJECT, "logs", "--no-color", "transfer-service"], cwd=ROOT,
                          capture_output=True, text=True, encoding="utf-8").stdout
    for line in logs.splitlines():
        if f"Transfer {transfer} accepted" in line:
            match = re.search(r"\[([0-9a-f]{32}),", line)
            if match:
                return match.group(1)
    return None


def main():
    c1, op = token("client1"), token("operator")
    src = http("POST", "/api/v1/accounts", c1, {"ownerId": U1, "currency": "UAH", "name": "spans-src"})["id"]
    dst = http("POST", "/api/v1/accounts", token("client2"), {"ownerId": U2, "currency": "UAH", "name": "spans-dst"})["id"]
    http("POST", f"/api/v1/accounts/{src}/deposits", op, {"amount": 10000, "currency": "UAH"}, {"Idempotency-Key": str(uuid.uuid4())})
    rows = []
    for version in VERSIONS:
        for index in range(TRANSFERS):
            transfer = http("POST", f"/api/{version}/transfers", c1, {"sourceAccountId": src, "destinationAccountId": dst,
                                                               "amount": {"value": 1.00, "currency": "UAH"}},
                     {"Idempotency-Key": str(uuid.uuid4())})
            for _ in range(60):
                transfer = http("GET", f"/api/v1/transfers/{transfer['id']}", c1)
                if transfer["status"] in TERMINAL:
                    break
                time.sleep(0.5)
            time.sleep(6)  # trace tail: transaction-service, state events, batched span export
            tid = trace_id(transfer["id"])
            try:
                data = json.load(urllib.request.urlopen(f"{JAEGER}/api/traces/{tid}"))["data"][0] if tid else {"spans": [], "processes": {}}
            except urllib.error.HTTPError as exception:
                raise SystemExit(f"trace {tid} not in Jaeger ({exception.code}): the stack must run with TRACING_SAMPLING_PROBABILITY=1.0")
            services = sorted({process["serviceName"] for process in data["processes"].values()})
            kafka = sum(1 for span in data["spans"] if span["operationName"].endswith((" send", " receive")))
            row = {"version": version, "transfer": transfer["id"], "status": transfer["status"], "mode": transfer.get("sagaMode"), "trace": tid,
                   "spans": len(data["spans"]), "kafka_spans": kafka, "services": len(services)}
            rows.append(row)
            print(row, flush=True)
    os.makedirs(os.path.join(ROOT, "saga-comparison", "results"), exist_ok=True)
    with open(os.path.join(ROOT, "saga-comparison", "results", OUT), "w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    for version in VERSIONS:
        span_counts = [row["spans"] for row in rows if row["version"] == version]
        kafka_counts = [row["kafka_spans"] for row in rows if row["version"] == version]
        print(f"{version}: spans median {statistics.median(span_counts)} (min {min(span_counts)}, max {max(span_counts)}), Kafka send/receive median {statistics.median(kafka_counts)}")


if __name__ == "__main__":
    main()
