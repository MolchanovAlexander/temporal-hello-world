# Temporal Java Hello World

A Java project containing a Temporal workflow demo and a small drone event-ingestion system built with Spring Boot, Kafka, Protocol Buffers, and PostgreSQL.

## Event-ingestion system

Drone accepts protobuf messages over HTTP and publishes them to Kafka. DBService consumes those messages and persists them in PostgreSQL.

### Components

- **Drone**: Spring Boot service exposing `POST /sendProtoBuf/` and `POST /testBatch?count=<number>`. It accepts serialized protobuf requests with a non-empty drone ID or generates and serially publishes random positions for `XPD001`, `XPD002`, and `XPD003` to Kafka. Invalid input or Kafka failures return an appropriate non-success HTTP status.
- **Kafka**: Broker for transferring drone messages from Drone to DBService. Both services connect using the internal Compose network and use the `drone-positions` topic.
- **DBService**: Spring Boot service consuming the configured Kafka topic, decoding each protobuf message, and writing its fields to PostgreSQL. It acknowledges a Kafka record only after the database write succeeds, so failed writes can be retried.
- **PostgreSQL 16**: Database used by DBService, with its data stored in a Compose-managed volume.

### Protobuf message

The shared `DronePosition` message has these fields:

| Field | Type |
|---|---|
| `drone_id` | `string` |
| `timestamp` | `int64` (Unix time in milliseconds) |
| `pos1` | `string` |
| `pos2` | `string` |

Both services use the generated definition from `shared-proto`. The HTTP endpoint accepts the serialized protobuf body with the `application/x-protobuf` content type.

### Persistence

DBService stores `drone_id`, `timestamp`, `pos1`, and `pos2` in the `drone_position` table. PostgreSQL generates the row's `id`; DBService uses that returned database ID in its WebSocket notification. On upgrade, existing rows are retained and receive the placeholder drone ID `UNKNOWN`; their timestamp remains `NULL` if the old schema did not store one. Database connection details are supplied through environment variables rather than hard-coded credentials.

### Docker Compose

`compose.yaml` runs Kafka, PostgreSQL 16, Drone, and DBService:

- **Kafka** runs as a single-node KRaft broker. Services on the Compose network connect to `kafka:9092`; tools running on the host connect to `localhost:29092`.
- **PostgreSQL 16** is available on `localhost:5432`. The defaults are database/user/password `drone`; override them with `POSTGRES_DB`, `POSTGRES_USER`, and `POSTGRES_PASSWORD`.
- **Drone** is built from `drone-service/Dockerfile`, listens on `localhost:8080`, and waits for Kafka health. `POST /sendProtoBuf/` accepts an `application/x-protobuf` `DronePosition` body with a non-empty drone ID; `POST /testBatch?count=<number>` generates and serially publishes that number of random positions round-robin for `XPD001`, `XPD002`, and `XPD003` to the `drone-positions` topic (count must be 1–1000). Each message uses its drone ID as the Kafka key.
- **DBService** is built from `db-service/Dockerfile`, listens on port `8081`, waits for healthy Kafka and PostgreSQL services, and consumes the `drone-positions` topic. It creates the `drone_position` table on startup, inserts each position with its timestamp, and receives the generated row ID from PostgreSQL. Kafka offsets are committed only after the database write succeeds; failures are retried. WebSocket clients can connect to `ws://localhost:8081/ws`; after a record is saved, connected clients receive `message saved to db <id>` with the generated database ID.
- Kafka and PostgreSQL have health checks and persistent named volumes. The default database credentials are for local development only and must be changed for any shared or deployed environment.

To connect a desktop database client (such as DBeaver or pgAdmin) to PostgreSQL, use:

| Setting | Value |
|---|---|
| Host | `localhost` |
| Port | `5432` |
| Database | `drone` |
| Username | `drone` |
| Password | `drone` |

The JDBC URL is `jdbc:postgresql://localhost:5432/drone`. These are the default local-development values; if you override the Compose `POSTGRES_DB`, `POSTGRES_USER`, or `POSTGRES_PASSWORD` variables, use those values instead. Applications running inside the Compose network must use `jdbc:postgresql://postgres:5432/drone` (or the configured database name), not `localhost`.

#### Opening a container

With the services running, use `docker compose exec -it <service> /bin/sh` to open an interactive shell in a container. For example:

```sh
docker compose exec -it kafka /bin/sh
docker compose exec -it postgres /bin/sh
docker compose exec -it drone-service /bin/sh
docker compose exec -it db-service /bin/sh
```

The Compose service names are `kafka`, `postgres`, `drone-service`, and `db-service`. To open PostgreSQL's interactive client directly instead of a shell:

```sh
docker compose exec -it postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB"'
```

If you are already in the PostgreSQL container shell, start the client with:

```sh
psql -U "$POSTGRES_USER" -d "$POSTGRES_DB"
```

At the `psql` prompt, list tables and view stored drone positions:

```sql
\dt
SELECT id, drone_id, timestamp, pos1, pos2 FROM drone_position ORDER BY id;
```

Exit the PostgreSQL client with `\q`.

#### Testing the WebSocket with WebSocket King

1. Start the services and open [WebSocket King](https://websocketking.com/).
2. Connect to `ws://localhost:8081/ws`.
3. Leave the connection open and submit a drone position using the `curl` example below (or another valid protobuf request). You do not need to send a message from WebSocket King.
4. After DBService saves the position, the WebSocket receives a text message such as `message saved to db 1`, where `1` is the position ID.

#### Local startup

Build and start all services:

```sh
docker compose up --build -d
```

Check readiness with `docker compose ps`; wait until Kafka and PostgreSQL report healthy and both application services are running.

To generate and publish a batch of 10 random positions, run:

```sh
curl -i -X POST 'http://localhost:8080/testBatch?count=10'
```

The endpoint publishes each protobuf to Kafka serially, waiting for each publish to complete before sending the next. It cycles through the three test drone IDs `XPD001`, `XPD002`, and `XPD003`, generating random positions for each. The drone ID is used as the Kafka key. It returns `202 Accepted` after all requested messages are published. Each one is then consumed and stored by DBService, which broadcasts the generated database ID to connected WebSocket clients. Counts outside `1`–`1000` return `400 Bad Request`; a Kafka error or timeout stops the batch and returns `500` with the number already published.

To send a serialized `DronePosition` protobuf manually, POST it to `http://localhost:8080/sendProtoBuf/` with the `application/x-protobuf` content type. This example sends a position for `drone_id="XPD001"` with `timestamp=1` (1 millisecond after the Unix epoch), `pos1="10"`, and `pos2="20"`:

```sh
printf '\x08\x01\x12\x02\x31\x30\x1a\x02\x32\x30\x22\x06XPD001' |
  curl -i -X POST http://localhost:8080/sendProtoBuf/ \
    -H 'Content-Type: application/x-protobuf' \
    --data-binary @-
```

A successful request returns `202 Accepted` with the body `Drone position accepted`.

Stop the services (named-volume data is preserved):

```sh
docker compose down
```

To also delete the persisted Kafka and PostgreSQL data, use `docker compose down -v` instead.

## TODO

- Implement a Temporal workflow for drone telemetry, using `drone_id` to coordinate each drone's position updates and durable follow-up actions.
