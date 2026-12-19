# ChangeStream2MQTT

Station configuration changes publish a QoS 2 ID-only notice on `welcomepi_stations/changed`. Grant the bridge write permission and registered kiosks read permission. The bridge skips internal scan guards, attendance receipts, cache revisions and station audit records. Digests and grants stay out of forwarded payloads and bridge logs.
Ingests MongoDB Atlas Changestream and replicates changes to MQTT

The bridge skips events from collections whose names start with `ledger_`
before forwarding, logging payloads, or sending Slack notifications. Direct
calls to the MQTT publisher also skip these collections. The Ledger publishes
its own minimal advancement events. The prefix check keeps private consent
records, recognition messages, prompts, and game records out of the bridge's
output.

## Docker configuration

Use the [Compose project](docker-compose.yml) to run the legacy bridge and directory tracker from the same image. They restart independently and connect directly to MongoDB. The tracker adds one PyMongo change stream. These processes create zero Atlas Database Triggers. The publisher polls the outbox and uses a separate MQTT account.

Use Docker Compose 2.30 or newer. From the repository root, prepare owner-readable `config/legacy.env` and `config/tracker.env`, each with its own `CHANGE_STREAM_DB`. The legacy file also contains the broker and notification settings. If you already keep these files in `/etc/changestream2mqtt`, link that directory as `config`. Compose reads raw environment files so literal dollar signs in credentials are preserved. A legacy environment file can look like this:

```dotenv
CHANGE_STREAM_DB=mongodb://mongo.example.com:27017/?replicaSet=rs0
MQTT_HOST=mqtt.example.com
```

For first deployment, install the indexes and roles, start and verify exactly one legacy worker with the internal collection exclusion, then start the tracker. The [Atlas M0 deployment guide](docs/atlas-m0.md) gives the commands, grants, pilot checks and rollback. Once commissioned, manage the project with:

```sh
docker compose build legacy
docker compose up -d
docker compose ps
```

The default services are `legacy` and `tracker`. Run `docker compose --profile setup run --rm indexes` with the separate installer credential for index setup. After broker review, `docker compose --profile publish up -d publisher` enables delivery to the pilot. To suspend that feed, run `docker compose --profile publish stop publisher`. Both default workers keep running. [Compose profiles](https://docs.docker.com/compose/how-tos/profiles/)

Compose 2.30 reads both default service environment files even when starting only `legacy`. A standalone deployment that needs only the legacy feed can keep using its existing environment file and the Dockerfile’s default command.

```sh
docker build -t changestream2mqtt .
docker run --env-file changestream2mqtt.env changestream2mqtt
```

### Environment variables

| Variable | Requirement | Default | Purpose |
| --- | --- | --- | --- |
| `CHANGE_STREAM_DB` | Required | Unset | MongoDB connection URI. The service watches the `makerauth` database. |
| `MQTT_HOST` | Optional | `127.0.0.1` | MQTT broker hostname or IP. Set this if the broker is unavailable at the container's loopback address. |
| `MQTT_PORT` | Optional | `1883` | MQTT broker port. |
| `MQTT_USER` | Required if the broker requires a username | Empty | MQTT username. An empty value disables MQTT authentication. |
| `MQTT_PW` | Required if the broker requires a password | Empty | MQTT password. The application uses it only with a non-empty `MQTT_USER`. |
| `LOGHOST` | Optional | Unset | Syslog destination for warnings and errors over UDP port `514`. When unset, the service logs to stderr at `INFO` level. |
| `REMOTE_GET_URL` | Optional | Unset | Legacy notification URL called with `GET` for `checkins` inserts. |
| `SLACK_WEBHOOK_URL` | Required for Slack notifications | Unset | Slack incoming webhook URL. |
| `SLACK_CHANNEL` | Required for Slack notifications | Unset | Channel value sent in the Slack webhook payload. |
| `SLACK_BOT_USERNAME` | Optional | `DoorBoto` | Username sent in Slack webhook payloads. |
| `SLACK_BOT_EMOJI_CHECKINS` | Optional | `:robot_face:` | Slack icon emoji for check-in notifications. |
| `SLACK_BOT_EMOJI_REJECTIONS` | Optional | `:octagonal_sign:` | Slack icon emoji for rejection notifications. |
| `SLACK_BOT_EMOJI_ACTIVEMEMBER` | Optional | `:+1:` | Slack icon emoji for active member notifications. |
| `CACHEDIR` | Optional | Unset | Writable container directory for the Slack user cache. |

Selected `checkins`, `rejections`, and active `members` changes can also be sent
to Slack through an incoming webhook. If either `SLACK_WEBHOOK_URL` or
`SLACK_CHANNEL` is missing, the service logs a warning and skips the Slack
notification.

## MQTT service status

Grant the service's MQTT account permission to publish to these topics,
including its Last Will on `ChangeStream2MQTT/status/mqtt`. The broker keeps
one retained QoS 1 message per topic. Subscribers can use `hostname` to
identify the publishing host or container.

| Topic | Events |
| --- | --- |
| `ChangeStream2MQTT/status` | `startup` on the first accepted MQTT connection. |
| `ChangeStream2MQTT/status/mqtt` | `connection_established`, `connection_resumed`, `connection_lost` via Last Will, `shutdown` on graceful exit, and `hourly`. |
| `ChangeStream2MQTT/status/mongodb` | `connection_established`, `connection_lost`, `connection_resumed`, and `hourly`. |

Every JSON message has a UTC `timestamp`, `hostname`, `event`, and `status`.
Connection status values include `connecting`, `connected`, and
`disconnected`. Startup uses `started` and adds `uname`, `executable`,
`entrypoint`, and `environment`. The `uname` field contains the output of
`uname -a`, with Python platform information as a fallback. The executable
and entry point each include a `name` and absolute `path`. The environment
object contains `MQTT_HOST`, `MQTT_USER`, and `LOGHOST` when configured.

The MQTT Last Will contains `message` set to `connection lost` and
`timestamp_kind` set to `will_configured`. Its timestamp records when the
service prepared the Will. The broker publishes that payload after an
unexpected disconnect. MongoDB loss messages include a short `reason`.
If PyMongo exhausts its recovery attempts, the service reports the stream
loss and exits with the original error.

### Hourly reports

The service reports at `:00` wall-clock time, starting at the next top of
the hour, even when MongoDB is idle. Each report includes UTC
`window_start` and `window_end` for the preceding clock hour. A change that
occurs exactly at `window_end` belongs to the next hour. The first report
covers activity since startup within that clock hour. Missed hourly reports
are skipped during a broker outage. The latest MongoDB connection state is
sent when MQTT reconnects.

Both reports include `uptime_seconds`. `mqtt_uptime_seconds` and
`mongodb_uptime_seconds` measure the current uninterrupted connection and
are zero while disconnected. For each counter below, `_total` covers the
current process lifetime and `_last_hour` covers the reported clock hour.

| Topic suffix | Counter | Meaning |
| --- | --- | --- |
| `/mqtt` | `change_messages_published` | Change publishes acknowledged by the broker through QoS 2, counted in the hour of acknowledgment. |
| `/mqtt` | `change_publish_failures` | Publish errors, including a disconnected submission that Paho may deliver later. |
| `/mqtt` | `change_messages_lost` | Definite publish rejections, such as a full client queue or invalid publish arguments. |
| `/mongodb` | `changes_received` | Events returned by the change stream, counted before collection filtering. |

MQTT reports also include `change_messages_pending`, the current count
awaiting a broker acknowledgment. A pending change can increase the
published counter after a reconnect. Intentional collection skips and status
publishes are excluded from the MQTT change counters.

## Slack user cache

Successful card-to-Slack-user lookups are cached in RAM. Cache keys use the
combination of the `holder`, `name`, and `uid` fields present on each event,
with card UIDs normalized to uppercase and names normalized for case and
whitespace. Repeated events with the same identity fields therefore avoid the
MongoDB lookup.

Set `CACHEDIR` to persist the cache between process restarts. The service
creates `slack_user_cache.json` under that directory and updates it atomically
after a successful lookup. If `CACHEDIR` is unset or empty, the cache remains
in RAM only. Delete the file and restart the service to clear persisted entries
after a card or Slack-user mapping changes. Invalid cache files are renamed
with a `.bad` extension and ignored so event processing can continue.

The Compose service mounts `legacy-cache` at `/var/cache/changestream2mqtt`.
Set `CACHEDIR=/var/cache/changestream2mqtt` in `legacy.env` to use it. For an
existing cache, retain its original volume or bind mount and matching `CACHEDIR`
with a site-specific Compose override when moving the legacy worker.

## WelcomePi directory workers

Keep the existing bridge service running. Deploy its internal collection exclusion before starting these independent processes against `makerauth` on a MongoDB 5+ replica set. Each command uses the existing `CHANGE_STREAM_DB` setting. Only the publisher needs MQTT settings.

| Command | Purpose and grants |
| --- | --- |
| `python directory_sync.py indexes` | Run once with an operator credential able to list/create collections and create indexes. Creates head, changes, checkpoint, marker and outbox under the `welcomepi_directory_` prefix, with journal uniqueness, outbox delivery and seven-day TTL indexes. Safe to rerun. |
| `python directory_sync.py roles` | On self-managed MongoDB, install the dedicated `welcomepiDirectoryReader`, `welcomepiDirectoryTracker` and `welcomepiDirectoryPublisher` roles. Rerunning replaces those three role definitions. Assign them to the intended accounts separately. The reader role grants only `find` on head and changes. |
| `python directory_sync.py track` | Supervise one independent worker with the tracker role. It needs the database watch privileges (`changeStream` and `find`), insert/update on the marker, insert on journal and outbox, and insert/update/remove on head and checkpoint. It commits head, checkpoint, changed IDs and the pending batch in one majority transaction. |
| `python directory_sync.py publish` | Enable only after the broker compatibility check. Use a separate account with `find` and `update` on the outbox and MQTT write on exactly `welcomepi-sync/v1/directory/update`. It marks a batch sent after QoS 2 acknowledgement. Duplicate delivery across a crash is expected. |

The tracker reads changes across members and cards up to an observed marker, at least once every ten seconds while caught up. It uses that marker's MongoDB cluster timestamp when reading projected records. Unavailable snapshots and large batches produce a revision hint. A lost resume point or directory collection drop/rename starts a new generation at a fresh marker. The old journal ages out by TTL. Run `python -m unittest discover` for wire compatibility and `python test_directory_replica.py 'mongodb://localhost:27017/?replicaSet=rs0'` against a disposable replica set for checkpoint/restart coverage.

When the outbox is empty, the publisher waits 0.5, 1, 2, 4 and then 8 seconds between checks. A new batch can wait up to eight seconds for the next idle check. After each acknowledged delivery the publisher checks immediately for more rows and resets the next idle wait to half a second. It skips MongoDB checks while MQTT is disconnected. This uses the existing outbox index and grants.

Keep the publisher stopped until operators have reviewed deployed wildcard subscriptions and ACLs and replayed representative captured legacy messages. Pilot one Pi before fleet publication. Stop the publisher independently during rollback. [Broker inspection, ACL examples and pilot checks](https://github.com/ManchesterMakerspace/makerspace-rails-2026/blob/master/tools/WelcomePi/MQTT.MD#directory-rollout)
