"""Credentials of the dev stack for the experiment scripts: the process environment first, then the repository's .env
(the file docker compose reads), then the dev default of .env.example. Keeps the scripts and the stack on the same values.
"""
import os

_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _dotenv():
    values = {}
    path = os.path.join(_ROOT, ".env")
    if os.path.exists(path):
        with open(path, encoding="utf-8") as file:
            for line in file:
                line = line.strip()
                if line and not line.startswith("#") and "=" in line:
                    key, value = line.split("=", 1)
                    values[key.strip()] = value.strip().strip('"').strip("'")
    return values


_FILE = _dotenv()


def env(name, default):
    return os.environ.get(name) or _FILE.get(name) or default


CLI_CLIENT_SECRET = env("BANK_CLI_CLIENT_SECRET", "bank-cli-dev-secret")
KEYCLOAK_ADMIN = env("KEYCLOAK_ADMIN", "admin")
KEYCLOAK_ADMIN_PASSWORD = env("KEYCLOAK_ADMIN_PASSWORD", "admin")
# realm users of infra/keycloak/realm-bank.json; users the driver creates itself (loadNNNN) keep password = login
USER_PASSWORDS = {
    "client1": env("BANK_CLIENT1_PASSWORD", "client1"),
    "client2": env("BANK_CLIENT2_PASSWORD", "client2"),
    "operator": env("BANK_OPERATOR_PASSWORD", "operator"),
    "admin": env("BANK_ADMIN_PASSWORD", "admin"),
}


def password(user):
    return USER_PASSWORDS.get(user, user)
