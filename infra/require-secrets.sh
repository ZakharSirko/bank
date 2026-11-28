#!/usr/bin/env bash
# Refuses a deployment whose .env leaves a secret unset, empty or at the development default of docker-compose.yml:
# compose would otherwise start silently with the published dev passwords. Values are never printed.
#   bash infra/require-secrets.sh <env file> [extra variable ...]
# Exit 0 when every secret is set to a non-default value, 1 otherwise (the offending names on stderr).
set -euo pipefail
env_file=${1:?usage: require-secrets.sh <env file> [extra variable ...]}
shift
compose="$(dirname "$0")/../docker-compose.yml"
[ -f "$compose" ] || compose=docker-compose.yml
required=(DB_PASSWORD KEYCLOAK_ADMIN_PASSWORD GATEWAY_CLIENT_SECRET BANK_CLI_CLIENT_SECRET BANK_CLIENT1_PASSWORD
          BANK_CLIENT2_PASSWORD BANK_OPERATOR_PASSWORD BANK_ADMIN_PASSWORD "$@")
failed=0
for name in "${required[@]}"; do
  value=$(grep -E "^${name}=" "$env_file" | tail -n 1 | cut -d= -f2- || true)
  value=${value%\"}; value=${value#\"}
  default=$(grep -oE "\\\$\\{${name}:-[^}]*\\}" "$compose" | head -n 1 | sed -E "s/^\\\$\\{${name}:-(.*)\\}$/\\1/" || true)
  if [ -z "$value" ]; then
    echo "secret $name is not set in $env_file" >&2; failed=1
  elif [ -n "$default" ] && [ "$value" = "$default" ]; then
    echo "secret $name still has the development default" >&2; failed=1
  fi
done
exit $failed
