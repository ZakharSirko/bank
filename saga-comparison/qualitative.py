"""Qualitative metrics of the saga versions: code size (non-empty lines without comments) per file group, and message types.

python saga-comparison/qualitative.py  ->  results/qualitative_loc.csv, results/qualitative_messages.csv
A file belongs to a version if it exists only for that version; mixed files (saga dispatcher, account command handler,
reply listener) form a separate "shared" group because their branches for different versions are intertwined.
"""
import csv
import os
import re

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT = os.path.join(ROOT, "saga-comparison", "results")
T = "transfer-service/src/main/java/ua/edu/transfer/transfers/"
A = "account-service/src/main/java/ua/edu/transfer/account/"
F = "fraud-service/src/main/java/ua/edu/transfer/fraud/"

GROUPS = {
    "v1": [T + "saga/SagaTransitions.java", T + "saga/SagaRetryScanner.java", T + "saga/HandleResult.java"],
    "v2": [T + "saga/ChoreographySaga.java", T + "saga/ChoreographyEvent.java", A + "saga/ChoreographyEvent.java",
           A + "messaging/ChoreographyListener.java", F + "messaging/ChoreographyEvent.java",
           F + "messaging/ChoreographyListener.java", "contracts/kafka/choreography-event.schema.json"],
    "v3": [T + "saga/RassSaga.java", T + "saga/RassTransitions.java", T + "saga/rass/ModePolicy.java",
           T + "saga/rass/CostModel.java", T + "saga/rass/RiskEstimator.java", T + "config/RassProperties.java",
           "transfer-service/src/main/resources/db/migration/V8__rass.sql"],
    "shared": [T + "saga/TransferSagaService.java", T + "saga/SagaMessenger.java", T + "saga/SagaMetrics.java",
               T + "saga/SagaRecorder.java", T + "saga/SagaStarter.java", T + "saga/SagaCommand.java",
               T + "saga/SagaMessageType.java", T + "messaging/SagaReplyListener.java", T + "domain/SagaVersion.java",
               T + "web/TransferVersionsController.java", T + "service/TransferRegistrar.java",
               A + "saga/AccountCommandHandler.java"],
}
TESTS = {
    "v1": ["SagaTransitionsTest.java"],
    "v3": ["RassTransitionsTest.java", "RassModelTest.java"],
    "all": ["SagaVersionsIntegrationTest.java"],
}


def code_lines(path):
    text = open(os.path.join(ROOT, path), encoding="utf-8").read()
    if path.endswith(".java"):
        text = re.sub(r"/\*.*?\*/", "", text, flags=re.S)
        lines = [ln for ln in text.splitlines() if ln.strip() and not ln.strip().startswith("//")]
    elif path.endswith(".sql"):
        lines = [ln for ln in text.splitlines() if ln.strip() and not ln.strip().startswith("--")]
    else:
        lines = [ln for ln in text.splitlines() if ln.strip()]
    return len(lines)


def find(name):
    for base, _, files in os.walk(ROOT):
        if name in files and "target" not in base:
            return os.path.relpath(os.path.join(base, name), ROOT).replace("\\", "/")
    raise FileNotFoundError(name)


os.makedirs(OUT, exist_ok=True)
with open(os.path.join(OUT, "qualitative_loc.csv"), "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["group", "kind", "files", "code_lines", "file_list"])
    for g, paths in GROUPS.items():
        w.writerow([g, "main", len(paths), sum(code_lines(p) for p in paths), " ".join(os.path.basename(p) for p in paths)])
    for g, names in TESTS.items():
        paths = [find(n) for n in names]
        w.writerow([g, "test", len(paths), sum(code_lines(p) for p in paths), " ".join(names)])

# Messages of a successful transfer (commands/events and replies in Kafka) per the saga code; compared with messages.csv
MESSAGES = [
    ("v1", "happy", "CheckFraud>FraudApproved; ReserveFunds>FundsReserved; CreditBeneficiary>Credited; ConfirmDebit>Debited", 8, 4),
    ("v1", "fraud reject", "CheckFraud>FraudRejected", 2, 1),
    ("v1", "credit failed", "...>CreditFailed; ReleaseFunds>FundsReleased", 8, 4),
    ("v2", "happy", "TransferRequested; FraudApproved; FundsReserved; Credited; Debited", 5, 5),
    ("v2", "fraud reject", "TransferRequested; FraudRejected", 2, 2),
    ("v3", "happy", "CheckFraud||ReserveFunds > FraudApproved, FundsReserved; SettleTransfer>Settled", 6, 3),
    ("v3", "fraud reject (speculative)", "CheckFraud||ReserveFunds > FraudRejected, FundsReserved; ReleaseFunds>FundsReleased", 6, 3),
    ("v3", "fraud reject (conservative)", "CheckFraud>FraudRejected", 2, 1),
]
with open(os.path.join(OUT, "qualitative_messages.csv"), "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["version", "path", "messages", "kafka_messages", "sequential_rounds"])
    w.writerows(MESSAGES)
print(open(os.path.join(OUT, "qualitative_loc.csv"), encoding="utf-8").read())
