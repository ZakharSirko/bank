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
TRANSFER_SRC = "transfer-service/src/main/java/ua/edu/transfer/transfers/"
ACCOUNT_SRC = "account-service/src/main/java/ua/edu/transfer/account/"
FRAUD_SRC = "fraud-service/src/main/java/ua/edu/transfer/fraud/"

GROUPS = {
    "v1": [TRANSFER_SRC + "saga/SagaTransitions.java", TRANSFER_SRC + "saga/SagaRetryScanner.java", TRANSFER_SRC + "saga/HandleResult.java"],
    "v2": [TRANSFER_SRC + "saga/ChoreographySaga.java", TRANSFER_SRC + "saga/ChoreographyEvent.java", ACCOUNT_SRC + "saga/ChoreographyEvent.java",
           ACCOUNT_SRC + "messaging/ChoreographyListener.java", FRAUD_SRC + "messaging/ChoreographyEvent.java",
           FRAUD_SRC + "messaging/ChoreographyListener.java", "contracts/kafka/choreography-event.schema.json"],
    "v3": [TRANSFER_SRC + "saga/RassSaga.java", TRANSFER_SRC + "saga/RassTransitions.java", TRANSFER_SRC + "saga/rass/ModePolicy.java",
           TRANSFER_SRC + "saga/rass/CostModel.java", TRANSFER_SRC + "saga/rass/RiskEstimator.java", TRANSFER_SRC + "config/RassProperties.java",
           "transfer-service/src/main/resources/db/migration/V8__rass.sql"],
    "shared": [TRANSFER_SRC + "saga/TransferSagaService.java", TRANSFER_SRC + "saga/SagaMessenger.java", TRANSFER_SRC + "saga/SagaMetrics.java",
               TRANSFER_SRC + "saga/SagaRecorder.java", TRANSFER_SRC + "saga/SagaStarter.java", TRANSFER_SRC + "saga/SagaCommand.java",
               TRANSFER_SRC + "saga/SagaMessageType.java", TRANSFER_SRC + "messaging/SagaReplyListener.java", TRANSFER_SRC + "domain/SagaVersion.java",
               TRANSFER_SRC + "web/TransferVersionsController.java", TRANSFER_SRC + "service/TransferRegistrar.java",
               ACCOUNT_SRC + "saga/AccountCommandHandler.java"],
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
with open(os.path.join(OUT, "qualitative_loc.csv"), "w", newline="", encoding="utf-8") as file:
    writer = csv.writer(file)
    writer.writerow(["group", "kind", "files", "code_lines", "file_list"])
    for group, paths in GROUPS.items():
        writer.writerow([group, "main", len(paths), sum(code_lines(path) for path in paths), " ".join(os.path.basename(path) for path in paths)])
    for group, names in TESTS.items():
        paths = [find(name) for name in names]
        writer.writerow([group, "test", len(paths), sum(code_lines(path) for path in paths), " ".join(names)])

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
with open(os.path.join(OUT, "qualitative_messages.csv"), "w", newline="", encoding="utf-8") as file:
    writer = csv.writer(file)
    writer.writerow(["version", "path", "messages", "kafka_messages", "sequential_rounds"])
    writer.writerows(MESSAGES)
print(open(os.path.join(OUT, "qualitative_loc.csv"), encoding="utf-8").read())
