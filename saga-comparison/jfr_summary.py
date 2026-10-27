"""CPU profile by library from JFR recordings (jdk.ExecutionSample): each sample belongs to the first (deepest)
non-JDK stack frame; samples with JDK frames only (GC, JIT, IO) are counted separately.

python saga-comparison/jfr_summary.py saga-comparison/results-final-prof/raw/profile_*.jfr
  -> results-final-prof/jfr_categories.csv (file, category, samples, share %); needs jfr from a JDK (JFR or JAVA_HOME)
"""
import collections
import csv
import json
import os
import subprocess
import sys

JFR = os.environ.get("JFR") or os.path.join(os.environ.get("JAVA_HOME", ""), "bin", "jfr")
CATS = [("logging", ("ch.qos.logback", "org.slf4j", "io.micrometer.core.instrument.binder.logging")),
        ("tracing/observation", ("io.micrometer.observation", "io.micrometer.tracing", "io.opentelemetry", "brave.")),
        ("metrics (Micrometer)", ("io.micrometer.core", "io.micrometer.prometheus", "io.prometheus")),
        ("JSON (Jackson)", ("com.fasterxml.jackson",)),
        ("Hibernate/JPA", ("org.hibernate", "jakarta.persistence")),
        ("JDBC/Hikari/PG", ("org.postgresql", "com.zaxxer.hikari")),
        ("Kafka client", ("org.apache.kafka",)),
        ("Spring Kafka", ("org.springframework.kafka",)),
        ("JWT/Security", ("com.nimbusds", "org.springframework.security")),
        ("Netty/Reactor (gateway)", ("io.netty", "reactor.", "org.springframework.cloud.gateway",
                                     "org.springframework.web.reactive", "org.springframework.http.server.reactive")),
        ("Tomcat/MVC", ("org.apache.tomcat", "org.apache.coyote", "org.apache.catalina", "org.springframework.web")),
        ("Redis client", ("io.lettuce",)),
        ("Spring other", ("org.springframework",)),
        ("own code (ua.edu)", ("ua.edu",))]


def category(frames):
    for fr in frames:
        name = fr["method"]["type"]["name"].replace("/", ".")
        if name.startswith(("java.", "jdk.", "sun.", "javax.")):
            continue
        for category, prefixes in CATS:
            if name.startswith(prefixes):
                return category
        return "other: " + ".".join(name.split(".")[:3])
    return "JDK only (GC/JIT/IO)"


rows = []
for path in sys.argv[1:]:
    out = subprocess.run([JFR, "print", "--json", "--stack-depth", "40", "--events", "jdk.ExecutionSample", path],
                         capture_output=True, text=True, encoding="utf-8").stdout
    ev = json.loads(out)["recording"]["events"]
    counts = collections.Counter(category(event["values"]["stackTrace"]["frames"]) for event in ev if event["values"].get("stackTrace"))
    total = sum(counts.values())
    print(f"== {path} ({total} samples)")
    for key, value in counts.most_common():
        rows.append({"file": os.path.basename(path), "category": key, "samples": value, "share_pct": round(100 * value / total, 1)})
        print(f"   {100 * value / total:5.1f} %  {key}")
if rows:
    path = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(sys.argv[1]))), "jfr_categories.csv")
    with open(path, "w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
