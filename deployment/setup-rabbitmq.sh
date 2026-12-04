
#!/usr/bin/env bash
set -euo pipefail

POLICY_NAME="skitrak-resort-limits"
QUEUE_PATTERN='^resort\.(10|[1-9])$'

POLICY='{
  "message-ttl": 600000,
  "max-length": 100000,
  "overflow": "reject-publish",
  "dead-letter-exchange": "skitrak.dl"
}'

if ! command -v rabbitmqctl >/dev/null 2>&1; then
    echo "ERROR: rabbitmqctl not found"
    exit 1
fi

echo "Configuring RabbitMQ resort queues..."

sudo rabbitmqctl set_policy -p / \
    --apply-to queues \
    "$POLICY_NAME" \
    "$QUEUE_PATTERN" \
    "$POLICY"

echo "Verifying RabbitMQ policy..."

sudo rabbitmqctl list_policies -p /

echo "RabbitMQ policy configuration completed."
