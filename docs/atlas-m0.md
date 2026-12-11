# Deploy ChangeStream2MQTT with MongoDB Atlas M0

Atlas hosts the `makerauth` database. Run ChangeStream2MQTT on an always-on host that can reach Atlas and your MQTT broker. One image runs three separate processes. The default command serves existing MQTT consumers, `track` maintains the WelcomePi journal, and `publish` sends committed revisions. You can commission the tracker and Rails API while the new MQTT publisher is stopped.

## 1. Connect the host to Atlas

1. Select the Atlas project and the **Free** cluster containing the Rails `makerauth` database. For a rehearsal, use a separate project and Free cluster with synthetic data. Both bridge programs explicitly select `makerauth`, even if the URI names another database. [Create a Free cluster](https://www.mongodb.com/docs/atlas/tutorial/deploy-free-tier-cluster/)
2. Under **Security → Database & Network Access**, add the bridge host’s public **egress** IP to the project IP access list. Include the actual egress IPs of Rails and kiosks that connect directly. The host needs DNS SRV resolution and outbound TCP access to the Atlas nodes. From the cluster’s **Connect → Drivers** dialog, copy the Python driver’s `mongodb+srv://` URI. Keep Atlas TLS certificate verification enabled. [Atlas connection prerequisites](https://www.mongodb.com/docs/atlas/connect-to-database-deployment/)
3. Confirm there is room for the existing application plus five new collections, seven days of change rows, projected outbox records, and their indexes. M0 has a 0.5 GB storage limit, 100 operations per second and 500 connections shared across the cluster. The legacy database watch also receives the internal writes before its application filter discards them. Monitor **Logical Size**, **Opcounter**, **Network** and **Connections** during the pilot. M0 permits the tracker’s collection-name filters. Its restriction on operators such as `$in` concerns filters on *database* names. [Atlas Free cluster limits](https://www.mongodb.com/docs/atlas/reference/free-shared-limitations/)

## 2. Create database roles and users in Atlas

A project administrator with database access management permissions can open **Database & Network Access → Custom Roles → Add New Custom Role**. Set the database to `makerauth` on every row. “All collections” below means database-wide access within `makerauth`. For a named collection enter its full literal name. Create the roles with the actions below, then assign them under **Database Users**. Restrict each user to the intended cluster and allow up to 30 seconds for role changes to propagate. The repository’s `python directory_sync.py roles` command uses self-managed MongoDB role commands. Atlas manages these grants through its control plane. [Configure custom roles](https://www.mongodb.com/docs/atlas/security-add-mongodb-roles/) · [Atlas action names](https://www.mongodb.com/docs/atlas/reference/custom-role-actions/) · [Configure database users](https://www.mongodb.com/docs/atlas/security-add-mongodb-users/)

| Database account or custom role | Collection scope in `makerauth` | Atlas actions |
| --- | --- | --- |
| Temporary index installer | All collections | `LIST_COLLECTIONS`, `CREATE_COLLECTION`, `CREATE_INDEX`, `LIST_INDEXES` |
| Existing legacy bridge, or a dedicated legacy reader for a new install | All collections | `FIND`, `CHANGE_STREAM` |
| `welcomepiDirectoryTracker` | All collections | `FIND`, `CHANGE_STREAM` |
| Same tracker | `welcomepi_directory_marker` | `INSERT`, `UPDATE` |
| Same tracker | `welcomepi_directory_head`, `welcomepi_directory_checkpoint` | `INSERT`, `UPDATE`, `REMOVE` |
| Same tracker | `welcomepi_directory_changes`, `welcomepi_directory_outbox` | `INSERT` |
| `welcomepiDirectoryPublisher` | `welcomepi_directory_outbox` | `FIND`, `UPDATE` |
| `welcomepiDirectoryReader` | `welcomepi_directory_head`, `welcomepi_directory_changes` | `FIND` |

Assign tracker and publisher roles to separate database users. Add the reader role to the existing Rails account and to each **tokenless** Pi’s existing application grants. A provisioned Pi uses its station bearer token for directory metadata and its existing MongoDB grants for member and card reads. Check the Pi users’ existing roles as well. A broader database-wide grant would also expose the marker, checkpoint and outbox. The two watchers need database-wide read and change-stream privileges because both call `database.watch()`. [MongoDB change stream access control](https://www.mongodb.com/docs/manual/changestreams/#access-control)

## 3. Prepare the image and configuration

On the bridge host, check out the approved revision containing [directory_sync.py](../directory_sync.py) and build from the repository root. The following commands use a POSIX shell and Docker.

```sh
image="changestream2mqtt:$(git rev-parse --short=12 HEAD)"
config=/etc/changestream2mqtt
docker build -t "$image" .
docker run --rm "$image" python directory_sync.py --help
```

Prepare owner-readable environment files outside the checkout in `$config`. Each file contains its own account’s `CHANGE_STREAM_DB`. Use the Atlas-generated URI and percent-encode reserved characters in the username and password. A password-based example has this shape. [Connection string formats](https://www.mongodb.com/docs/manual/reference/connection-string-formats/)

```dotenv
CHANGE_STREAM_DB=mongodb+srv://DB_USER:ENCODED_PASSWORD@CLUSTER_HOST/makerauth?authSource=admin&retryWrites=true&w=majority
```

| Environment file | Contents |
| --- | --- |
| `indexes.env` | Temporary installer URI. Retire this credential after verifying the indexes. |
| `legacy.env` | Legacy reader URI and existing `MQTT_HOST`, `MQTT_PORT`, `MQTT_USER` and `MQTT_PW` settings. Preserve deployed Slack, status, webhook and cache configuration. |
| `tracker.env` | Tracker URI only. |
| `publisher.env` | Publisher URI and the dedicated MQTT account’s host, port, username and password. |

The bridge speaks plain MQTT to its configured listener. Use a protected broker network or a TLS tunnel reachable **from the container** for an encrypted broker connection. The Atlas URI secures the separate database connection. [Bridge configuration and status topics](../README.md#docker-configuration)

## 4. Install indexes, deploy the legacy bridge and start one tracker

```sh
docker run --rm --env-file "$config/indexes.env" "$image" python directory_sync.py indexes
```

In Atlas Data Explorer, verify all five `welcomepi_directory_*` collections from the table above. On `changes`, verify the unique compound index on `generation, revision`. On `outbox`, verify the compound index on `sent, _id`. Both collections need a TTL index on `expiresAt` with `expireAfterSeconds: 0`. The installer can be rerun.

Upgrade each existing legacy bridge using its current supervisor, broker settings and volume mounts. Verify it is running the `welcomepi_directory_` exclusion before the tracker’s first write. For a **first installation**, the first command below starts the legacy worker. An existing installation should already have that worker. Running a second legacy watcher for the same feed duplicates deliveries.

```sh
# First installation only
docker run -d --name changestream-legacy --restart unless-stopped \
  --env-file "$config/legacy.env" "$image"

# Both new and existing installations
docker run -d --name changestream-tracker --restart unless-stopped \
  --env-file "$config/tracker.env" "$image" python directory_sync.py track
```

Confirm that the broker reports the existing bridge online on `ChangeStream2MQTT/status/mongodb` and that an existing consumer still receives its expected topics. Deploy the companion Rails directory endpoints with the reader grants. Leave the directory publisher stopped.

## 5. Prove a quiet checkpoint and a pinned read

Run this from the Docker host during a quiet interval. It uses the tracker’s Atlas connection, reads the majority-committed head twice, and reads at most one projected ID from each source collection at the second timestamp. It prints only the generation, revision and timestamp. The head exists only after the tracker’s checkpoint transaction commits. [MongoDB snapshot reads](https://www.mongodb.com/docs/manual/reference/read-concern-snapshot/)

```sh
docker exec -i changestream-tracker python - <<'PY'
import os
import time
from bson.timestamp import Timestamp
from pymongo import MongoClient
from pymongo.read_concern import ReadConcern

with MongoClient(os.environ["CHANGE_STREAM_DB"], serverSelectionTimeoutMS=10000) as client:
    db = client.get_database("makerauth", read_concern=ReadConcern("majority"))
    def head():
        row = db.welcomepi_directory_head.find_one({"_id": "directory"})
        if not row or not -5 <= time.time() - row["snapshotTime"][0] <= 60:
            raise SystemExit("Directory head missing or stale. Check tracker access, logs and clocks.")
        return row

    first = head()
    time.sleep(15)
    second = head()
    if first["generation"] != second["generation"] or second["snapshotTime"] <= first["snapshotTime"]:
        raise SystemExit("Continuity or source progress unverified. Inspect tracker and retry.")
    stamp = Timestamp(*second["snapshotTime"])
    with client.start_session(causal_consistency=False) as session:
        for name in ("members", "cards"):
            with db[name].aggregate([{"$limit": 1}, {"$project": {"_id": 1}}],
                                    session=session, readConcern={"level": "snapshot", "atClusterTime": stamp}) as rows:
                next(rows, None)
    print("Verified", second["generation"], first["revision"], "->", second["revision"], second["snapshotTime"])
PY
```

With no member or card writes, expect equal revision numbers and an advancing timestamp. For a server-selection timeout, verify DNS, outbound access and the host’s egress IP. For an authorization error, check the database user in `tracker.env` against the tracker rows above, including database-wide `CHANGE_STREAM`. Through Rails, verify that a current station bearer gets HTTP 200 from `GET /api/welcomepi/directory/head`. Use that head’s generation and revision for `GET /api/welcomepi/directory/changes?generation=GENERATION&after=REVISION&target=REVISION` and expect an empty changes page. A 401 calls for correcting the station token. A 503 calls for checking tracker progress, Atlas grants, clocks and tier throttling. A 410 during repair calls for a fresh verified snapshot.

## 6. Enable one pilot and retain a rollback path

Inspect deployed broker ACLs and matching wildcard subscriptions, including offline persistent clients. Replay captured inserts, updates (including a null lookup), replacements and key-only deletes through an isolated copy of a deployed legacy consumer. Compare the topic, payload bytes, QoS and retain flag. After those checks, grant the publisher write access to **only** `welcomepi-sync/v1/directory/update` and grant one pilot Pi read access. Preserve the existing legacy ACLs.

```sh
docker run -d --name changestream-directory-publisher --restart unless-stopped \
  --env-file "$config/publisher.env" "$image" python directory_sync.py publish
```

Use a test assignment followed by revocation. Verify the pilot sees both, including after a reconnect, and that the legacy consumer still receives one publication per source change. A pilot subscriber should receive an `update` envelope at QoS 2 with retain false. The publisher sets `sent: true` on the outbox row after broker acknowledgement. A repeated revision after publisher restart is safe for the Pi to discard. During three unchanged awake intervals, use client-side command counts to verify three head checks and zero directory record queries. Dim, sleep and wake the pilot before enabling the fleet. [Kiosk commissioning and rollout](https://github.com/ManchesterMakerspace/makerspace-rails-2026/blob/8cc1c2a8fc4e83d6623a345b0f247603d6d4fe4c/tools/WelcomePi/MQTT.MD#directory-rollout)

For rollback, stop the new publisher with `docker stop changestream-directory-publisher`, disable its deployment in the supervisor and restore the previous kiosk release. Keep the legacy worker and its prefix exclusion running. Preserve the journal and checkpoint for resume. A lost MongoDB resume history starts a new generation and requires a fresh verified snapshot on the Pi.
