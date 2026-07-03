# Kafka Topic Listener

Standalone prototype app that subscribes to the Mojaloop Kafka topics
carrying quote and transfer messages, and logs the decoded payload shape of
every message as it arrives. Built to observe real message structure while
manually running a quote-send / transfer-send flow — see
`docs/kafka-topics-quote-transfer.md` at the repo root for how these topics
were identified.

## Topics watched

- `topic-quotes-post` — fires on `POST /quotes` (quote-send initiation)
- `topic-quotes-put` — quote callback / response
- `topic-transfer-prepare` — fires on `POST /transfers` (transfer-send initiation)
- `topic-transfer-fulfil` — fires on `PUT /transfers/{id}` (commit/abort/reject)
- `topic-notification-event` — central-ledger's result, consumed by ml-api-adapter to build the FSP callback

## Important: broker reachability

This app runs **outside** the mojaloop Docker network, so it needs the
Kafka broker's host-mapped port, not the internal `kafka:29092` address.

- `quoting-service/docker-compose.yml` and `ml-api-adapter/docker-compose.yml`
  map `9092:9092` to the host, so `localhost:9092` works if you're running
  either of those stacks directly.
- `ml-core-test-harness/docker-compose.yml` has the `9092:9092` port mapping
  **commented out** on the `kafka` service. If you're running the full test
  harness, you'll need to either:
  1. Uncomment the port mapping in `ml-core-test-harness/docker-compose.yml`
     and restart the `kafka` container, or
  2. Run this listener inside the same Docker network instead (e.g. via a
     throwaway container attached to `mojaloop-net`).

Set `KAFKA_BROKERS` if your broker isn't on `localhost:9092`.

## Usage

```bash
cd kafka-topic-listener
npm install
npm start
```

Optional env vars:

```bash
KAFKA_BROKERS=localhost:9092 KAFKA_GROUP_ID=kafka-topic-listener-prototype npm start
```

Do not reuse an existing service consumer group (e.g.
`group-quotes-handler-post`) — that would steal partitions from
quoting-service/central-ledger's real consumers and break the running
stack. The default group id here (`kafka-topic-listener-prototype`) is
unique and safe.

Then, in another terminal, run the quote-send and transfer-send requests
(e.g. via the Postman collection) and watch this console for the message
shapes as they land on each topic.

## Notes on payload shape

- Quote topics carry `content.payload` as a plain JSON object.
- Transfer topics carry `content.payload` as a base64-encoded `data:...;base64,...`
  string. This app decodes it automatically into `content.payloadDecoded` for
  readability — the original raw field is left untouched alongside it.
