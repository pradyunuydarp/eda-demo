#!/usr/bin/env bash
# Walks through the seven lessons of this project and checks each one.
# Lessons 1-6 use the broker topology (the default); lesson 7 the mediator topology.
#
# Start the system first:
#   ./mvnw -q package -DskipTests
#   docker compose up -d --build --wait
# Then:
#   scripts/demo.sh
#
# Needs bash, curl and docker compose. No jq.
set -euo pipefail

cd "$(dirname "$0")/.." # docker compose needs the folder with docker-compose.yml

ORDERS=http://localhost:9001
NOTIFICATIONS=http://localhost:9004
RABBIT_API=http://localhost:15672/api
RABBIT_AUTH=guest:guest # RabbitMQ's local-dev default login
KITCHEN_QUEUE=kitchen-service.payment-approved
PAYMENT_DLQ=payment-service.order-placed.dlq
MEDIATOR_EVENT_QUEUE=order-mediator.order-placed

# ---------------------------------------------------------------- helpers

heading() { printf '\n=== %s ===\n' "$*"; }
info() { printf '  %s\n' "$*"; }
ok() { printf '  OK: %s\n' "$*"; }
fail() {
  printf '  FAIL: %s\n' "$*" >&2
  exit 1
}

# Tiny JSON readers (no jq needed). They read JSON on stdin and print the first match.
json_string() { { grep -o "\"$1\":\"[^\"]*\"" || true; } | head -n1 | cut -d'"' -f4; }
json_number() { { grep -o "\"$1\":[0-9]*" || true; } | head -n1 | cut -d: -f2; }

new_id() { cat /proc/sys/kernel/random/uuid 2>/dev/null || uuidgen | tr 'A-Z' 'a-z'; }

wait_for_url() { # wait_for_url <url> [curl options]
  local url=$1
  shift
  for _ in $(seq 1 60); do
    curl -sf "$@" "$url" >/dev/null 2>&1 && return 0
    sleep 1
  done
  fail "$url is not reachable. Did you run: docker compose up -d --build --wait ?"
}

place_order() { # place_order <customer> <item> <quantity> <price> [topology]  -> prints the order id
  local body response code url="$ORDERS/orders"
  [[ -n ${5:-} ]] && url="$url?topology=$5" # broker (the default) or mediator
  body=$(printf '{"customerName":"%s","items":[{"name":"%s","quantity":%s,"price":%s}]}' "$1" "$2" "$3" "$4")
  response=$(curl -s -w '\n%{http_code}' -X POST "$url" -H 'Content-Type: application/json' -d "$body")
  code=$(tail -n1 <<<"$response")
  [[ $code == 202 ]] || fail "POST /orders answered $code, expected 202 Accepted"
  head -n1 <<<"$response" | json_string id
}

order_status() { curl -s "$ORDERS/orders/$1" | json_string status; }

wait_for_status() { # wait_for_status <order id> <status> [seconds]
  local id=$1 want=$2 seconds=${3:-30} status=""
  for _ in $(seq 1 "$seconds"); do
    status=$(order_status "$id")
    [[ $status == "$want" ]] && return 0
    sleep 1
  done
  fail "order $id is '$status', expected $want after ${seconds}s"
}

notifications_for() { curl -s "$NOTIFICATIONS/notifications?orderId=$1"; }

wait_for_notifications() { # wait_for_notifications <order id> <event type>...
  local id=$1 feed=""
  shift
  for _ in $(seq 1 15); do
    feed=$(notifications_for "$id")
    local missing=0
    for type in "$@"; do
      grep -q "\"eventType\":\"$type\"" <<<"$feed" || missing=1
    done
    ((missing == 0)) && return 0
    sleep 1
  done
  fail "notification-service is missing one of [$*] for order $id"
}

queue_field() { # queue_field <queue> <field>: a number from the management API, 0 if missing
  local n
  n=$(curl -s -u "$RABBIT_AUTH" "$RABBIT_API/queues/%2F/$1" | json_number "$2")
  echo "${n:-0}"
}

# The management API refreshes queue statistics every few seconds, so we poll.
wait_for_queue_field() { # wait_for_queue_field <queue> <field> <value> [seconds]
  local queue=$1 field=$2 want=$3 seconds=${4:-30} got=""
  for _ in $(seq 1 "$seconds"); do
    got=$(queue_field "$queue" "$field")
    [[ $got == "$want" ]] && return 0
    sleep 1
  done
  fail "queue $queue has $field=$got, expected $want"
}

publish() { # publish <routing key> <payload>: put a message on canteen.events through the management API
  local payload=${2//\"/\\\"} # the payload travels inside a JSON string, so escape its quotes
  local result
  result=$(curl -s -u "$RABBIT_AUTH" -H 'Content-Type: application/json' \
    -X POST "$RABBIT_API/exchanges/%2F/canteen.events/publish" \
    -d "{\"routing_key\":\"$1\",\"payload\":\"$payload\",\"payload_encoding\":\"string\",\"properties\":{\"content_type\":\"application/json\",\"delivery_mode\":2}}")
  grep -q '"routed":true' <<<"$result" || fail "publish to $1 was not routed: $result"
}

kitchen_logs() { docker compose logs --no-color --no-log-prefix kitchen-service; }

history_of() { curl -s "$ORDERS/orders/$1" | grep -o '"event":"[A-Za-z]*"' | cut -d'"' -f4 | tr '\n' ' '; }

exchange_type() { curl -s -u "$RABBIT_AUTH" "$RABBIT_API/exchanges/%2F/$1" | json_string type; }

bindings_of() { # bindings_of <exchange>: one "<routing key> -> <queue>" line per binding, from the management API
  curl -s -u "$RABBIT_AUTH" "$RABBIT_API/exchanges/%2F/$1/bindings/source" |
    grep -oE '"(destination|routing_key)":"[^"]*"' | cut -d'"' -f4 | paste - - |
    while read -r queue key; do printf '%s -> %s\n' "$key" "$queue"; done
}

# Run a docker compose command, show it, and only print compose's own output if it fails.
compose() {
  local out
  printf '  $ docker compose %s\n' "$*"
  out=$(docker compose "$@" 2>&1) || {
    printf '%s\n' "$out" >&2
    fail "docker compose $* failed"
  }
}

# If a lesson fails half way, don't leave the kitchen stopped or scaled up.
trap 'code=$?; if ((code != 0)); then echo "Restoring one kitchen-service instance..."; docker compose up -d --scale kitchen-service=1 kitchen-service >/dev/null 2>&1 || true; fi' EXIT

# ---------------------------------------------------------------- lessons

heading "0. Is everything up?"
wait_for_url "$ORDERS/actuator/health"
wait_for_url "$NOTIFICATIONS/actuator/health"
wait_for_url "$RABBIT_API/overview" -u "$RABBIT_AUTH"
ok "order-service, notification-service and the RabbitMQ management API answer"

heading "1. Happy path: OrderPlaced -> PaymentApproved -> OrderReady"
id=$(place_order "Asha" "Masala dosa" 2 3.50)
info "POST /orders answered 202 Accepted. Order $id is PENDING; now we poll GET /orders/$id"
wait_for_status "$id" READY 30
info "history: $(history_of "$id")"
ok "order $id is READY (eventual consistency: it got there a few seconds after we asked)"
wait_for_notifications "$id" OrderPlaced PaymentApproved OrderReady
ok "notification-service got its own copy of OrderPlaced, PaymentApproved and OrderReady (fan-out)"

heading "2. Choreography branch: an expensive order is declined"
id=$(place_order "Big Spender" "Thali" 20 6.00) # total 120.00, the card limit is 100.00
wait_for_status "$id" DECLINED 30
wait_for_notifications "$id" OrderPlaced PaymentDeclined
sleep 3 # give the kitchen time to do something wrong
[[ $(order_status "$id") == DECLINED ]] || fail "order $id left DECLINED"
grep -q "\"eventType\":\"OrderReady\"" <<<"$(notifications_for "$id")" && fail "a declined order was cooked"
grep -q "$id" <<<"$(kitchen_logs)" && fail "the kitchen saw declined order $id"
ok "order $id is DECLINED and never reached the kitchen: it only listens to payment.approved"

heading "3. Temporal decoupling: the kitchen is down, nothing is lost"
compose stop kitchen-service
ids=()
for name in Bala Chitra Dev; do ids+=("$(place_order "$name" "Idli" 2 1.50)"); done
for id in "${ids[@]}"; do wait_for_status "$id" PAID 30; done
ok "3 orders are PAID; payment-service did its job without the kitchen"
wait_for_queue_field "$KITCHEN_QUEUE" messages 3 30
info "curl -u guest:guest $RABBIT_API/queues/%2F/$KITCHEN_QUEUE  ->  \"messages\":$(queue_field "$KITCHEN_QUEUE" messages)"
ok "the 3 PaymentApproved events wait in the durable queue $KITCHEN_QUEUE"
compose start kitchen-service
for id in "${ids[@]}"; do wait_for_status "$id" READY 90; done
ok "kitchen-service is back, worked through the queue, and all 3 orders are READY"

heading "4. Competing consumers: 3 kitchen instances share one queue"
compose up -d --wait --scale kitchen-service=3 kitchen-service
wait_for_queue_field "$KITCHEN_QUEUE" consumers 3 60
info "$KITCHEN_QUEUE now has 3 consumers"
ids=()
for i in 1 2 3 4 5 6; do ids+=("$(place_order "Student $i" "Vada" 1 2.00)"); done
for id in "${ids[@]}"; do wait_for_status "$id" READY 60; done
logs=$(kitchen_logs)
instances=()
for id in "${ids[@]}"; do
  line=$(grep -m1 "Order $id is ready" <<<"$logs" || true)
  [[ -n $line ]] || fail "no kitchen log line for order $id"
  instance=$(sed 's/.*cooked by kitchen instance \([^ ]*\).*/\1/' <<<"$line")
  info "order $id cooked by kitchen instance $instance"
  instances+=("$instance")
done
distinct=$(printf '%s\n' "${instances[@]}" | sort -u | wc -l | tr -d ' ')
((distinct >= 2)) || fail "all 6 orders were cooked by the same instance"
ok "$distinct different kitchen instances cooked the 6 orders; each order was cooked once"
compose up -d --wait --scale kitchen-service=1 kitchen-service
ok "scaled back to 1 kitchen instance"

heading "5. Idempotent consumer: the same OrderPlaced arrives twice"
event_id=$(new_id)
order_id="dup-$(new_id | cut -c1-8)"
payload="{\"eventId\":\"$event_id\",\"eventType\":\"OrderPlaced\",\"occurredAt\":\"$(date -u +%Y-%m-%dT%H:%M:%SZ)\",\"orderId\":\"$order_id\",\"customerName\":\"Echo\",\"items\":[],\"total\":4.00}"
publish order.placed "$payload"
publish order.placed "$payload"
info "published OrderPlaced $event_id twice (POST $RABBIT_API/exchanges/%2F/canteen.events/publish)"
for _ in $(seq 1 20); do
  grep -q "Duplicate OrderPlaced $event_id" <<<"$(docker compose logs --no-color payment-service)" && break
  sleep 1
done
payment_logs=$(docker compose logs --no-color --no-log-prefix payment-service)
grep "$event_id" <<<"$payment_logs" | sed 's/^/    /'
payments=$(grep -c "Payment APPROVED for order $order_id" <<<"$payment_logs" || true)
duplicates=$(grep -c "Duplicate OrderPlaced $event_id" <<<"$payment_logs" || true)
[[ $payments == 1 && $duplicates == 1 ]] || fail "expected 1 payment and 1 duplicate, got $payments and $duplicates"
ok "payment-service charged once and ignored the duplicate"
info "(order-service logs 'unknown order' for $order_id: we made that order up)"

heading "6. Poison message: malformed events end up in the dead-letter queue"
before=$(queue_field "$PAYMENT_DLQ" messages)
publish order.placed "{\"eventId\":\"$(new_id)\",\"eventType\":\"OrderPlaced\",\"customerName\":\"Mallory\",\"total\":5.00}"
publish order.placed "this is not json"
info "published an OrderPlaced without orderId, and a message that is not JSON"
wait_for_queue_field "$PAYMENT_DLQ" messages $((before + 2)) 30
ok "$PAYMENT_DLQ went from $before to $((before + 2)) messages; the queue itself keeps flowing"
info "notification-service also got both, so notification-service.all-events.dlq has them too"
info "look at them: RabbitMQ UI -> Queues -> $PAYMENT_DLQ -> Get messages"

heading "7. Mediator topology: one event mediator runs the same flow"
id=$(place_order "Farah" "Pongal" 2 3.50 mediator)
info "POST /orders?topology=mediator answered 202. OrderPlaced went to the mediator's event queue $MEDIATOR_EVENT_QUEUE"
wait_for_status "$id" READY 30
grep -q '"topology":"MEDIATOR"' <<<"$(curl -s "$ORDERS/orders/$id")" || fail "order $id is not a mediated order"
info "history: $(history_of "$id")"
ok "mediated order $id is READY; order-service only applied the mediator's status changes"
declined=$(place_order "Big Spender" "Thali" 20 6.00 mediator) # total 120.00, over the card limit
wait_for_status "$declined" DECLINED 30
sleep 3 # give the kitchen time to do something wrong
[[ $(order_status "$declined") == DECLINED ]] || fail "order $declined left DECLINED"
grep -q "$declined" <<<"$(kitchen_logs)" && fail "the kitchen saw declined order $declined"
ok "mediated order $declined is DECLINED; the mediator never sent it to the kitchen"

info "the mediator's step log for $id (docker compose logs order-mediator | grep <id>):"
steps=$(docker compose logs --no-color --no-log-prefix order-mediator | grep "\[order $id\]" || true)
sed 's/^/    /' <<<"$steps"
for step in "sent ChargePayment" "sent OrderStatusChanged(PAID)" "sent PrepareOrder" "-> COMPLETED" \
  "sent OrderStatusChanged(READY)"; do
  grep -qF -e "$step" <<<"$steps" || fail "the mediator's log for $id has no '$step'"
done
ok "one place knows the whole flow and its state: order-mediator"

[[ $(notifications_for "$id") == "[]" ]] || fail "an event of mediated order $id reached canteen.events"
ok "notification-service (bound to # on canteen.events) saw nothing of $id: the processors replied only to the mediator"

[[ $(exchange_type canteen.mediator) == direct ]] || fail "canteen.mediator is not a direct exchange"
mediator_bindings=$(bindings_of canteen.mediator)
info "canteen.mediator is a direct exchange. Its bindings (routing key -> queue):"
sed 's/^/    /' <<<"$mediator_bindings"
while read -r key _ queue; do
  [[ $key == "$queue" ]] || fail "routing key $key goes to $queue: expected the queue's own name"
done <<<"$mediator_bindings"
[[ -z $(cut -d' ' -f1 <<<"$mediator_bindings" | sort | uniq -d) ]] || fail "a routing key reaches two queues"
for queue in "$MEDIATOR_EVENT_QUEUE" payment-service.charge-payment kitchen-service.prepare-order order-service.order-status; do
  wait_for_queue_field "$queue" consumers 1 30
done
info "event queue and channels: $MEDIATOR_EVENT_QUEUE, payment-service.charge-payment, kitchen-service.prepare-order and order-service.order-status have 1 consumer each"
ok "each routing key reaches exactly one queue, read by one processor: point-to-point channels (queue model)"

[[ $(exchange_type canteen.events) == topic ]] || fail "canteen.events is not a topic exchange"
copies=$(bindings_of canteen.events | grep -E '^(order\.placed|#) -> ' || true)
info "canteen.events is a topic exchange. An event with routing key order.placed is copied to:"
sed 's/^/    /' <<<"$copies"
(($(wc -l <<<"$copies") >= 2)) || fail "order.placed should reach at least two queues"
ok "the broker topology broadcasts each event to every subscriber (topic model); the mediator addresses one queue at a time"

printf '\nPASS: all seven lessons worked.\n'
