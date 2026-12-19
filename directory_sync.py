"""Independent WelcomePi journal and optional outbox publisher. Legacy runs separately."""
import argparse
from datetime import datetime, timedelta, timezone
import logging
import os
import time
from uuid import uuid4

from bson.json_util import dumps
import paho.mqtt.client as mqtt
from pymongo import MongoClient, ReadPreference
from pymongo.errors import OperationFailure, PyMongoError
from pymongo.read_concern import ReadConcern
from pymongo.write_concern import WriteConcern

TOPIC = "welcomepi-sync/v1/directory/update"
PREFIX = "welcomepi_directory_"
HEAD, JOURNAL, STATE, MARKER, OUTBOX = (PREFIX + suffix for suffix in
                                      ("head", "changes", "checkpoint", "marker", "outbox"))
FIELDS = {
    "members": ("firstname", "lastname", "status", "role", "expirationTime", "merged_at",
                "resource_manager_shop_ids", "member_contract_signed_date"),
    "cards": ("uid", "member_id", "validity"),
}
PIPELINE = [{"$match": {"$or": [
    {"ns.coll": {"$in": [*FIELDS, MARKER]}}, {"to.coll": {"$in": list(FIELDS)}},
    {"operationType": {"$in": ["dropDatabase", "invalidate"]}},
]}}]
MAJORITY = WriteConcern("majority")
LOG = logging.getLogger(__name__)


class CheckpointChanged(Exception):
    pass


def indexes(db):
    for name in (HEAD, STATE, MARKER, JOURNAL, OUTBOX):
        if name not in db.list_collection_names():
            db.create_collection(name)
    db[JOURNAL].create_index([("generation", 1), ("revision", 1)], unique=True)
    db[OUTBOX].create_index([("sent", 1), ("_id", 1)])
    for name in (JOURNAL, OUTBOX):
        db[name].create_index("expiresAt", expireAfterSeconds=0)


def install_roles(db):
    def grant(collection, *actions):
        return {"resource": {"db": db.name, "collection": collection}, "actions": list(actions)}

    roles = {
        "welcomepiDirectoryReader": [grant(HEAD, "find"), grant(JOURNAL, "find")],
        "welcomepiDirectoryTracker": [
            grant("", "find", "changeStream"),
            grant(MARKER, "insert", "update"),
            grant(STATE, "insert", "update", "remove"),
            grant(HEAD, "insert", "update", "remove"),
            grant(JOURNAL, "insert"), grant(OUTBOX, "insert"),
        ],
        "welcomepiDirectoryPublisher": [grant(OUTBOX, "find", "update")],
    }
    for name, privileges in roles.items():
        command = "updateRole" if db.command("rolesInfo", name)["roles"] else "createRole"
        db.command(command, name, privileges=privileges, roles=[])


def batch_document(db, generation, after, changes, stamp):
    batch = {"generation": generation, "after": after, "revision": after + len(changes)}
    if len(changes) > 100:
        return batch  # Size-bounded gap hint. The durable journal retains every ID.
    records = []
    try:
        for collection, fields in FIELDS.items():
            ids = [key for name, key in changes if name == collection]
            if not ids:
                continue
            rows = db[collection].aggregate([
                {"$match": {"_id": {"$in": ids}}},
                {"$project": dict.fromkeys(fields, 1)},
            ], readConcern={"level": "snapshot", "atClusterTime": stamp})
            by_id = {row["_id"]: row for row in rows}
            for key in ids:
                records.append({"collection": collection, "id": key, "record": by_id.get(key)})
    except OperationFailure as error:
        if error.code not in (239, 246):  # SnapshotTooOld / SnapshotUnavailable during catch-up.
            raise
        return batch
    if len(dumps(records).encode()) <= 128 * 1024:
        batch["changes"] = records
    return batch


def commit_marker(db, state, marker, changes):
    stamp = marker["clusterTime"]
    generation = state.get("generation") or uuid4().hex
    after = state.get("revision", 0)
    # The first marker establishes a base snapshot for a new generation.
    changes = changes if state.get("generation") else {}
    revision = after + len(changes)
    expires = datetime.fromtimestamp(stamp.time, timezone.utc) + timedelta(days=7)
    head = {"generation": generation, "revision": revision, "snapshotTime": [stamp.time, stamp.inc]}
    checkpoint = {"_id": "directory", "token": marker["_id"], **head}
    rows = [{"generation": generation, "revision": n, "collection": name, "id": key,
             "deleted": deleted, "expiresAt": expires}
            for n, ((name, key), deleted) in enumerate(changes.items(), after + 1)]
    announcement = batch_document(db, generation, after, changes, stamp) if rows else None
    if not state:
        announcement = {"generation": generation, "after": 0, "revision": 0}

    def commit(session):
        result = db[STATE].replace_one({"_id": "directory", "token": state.get("token")},
                                       checkpoint, upsert=not state, session=session)
        if not (result.matched_count or result.upserted_id):
            raise CheckpointChanged()
        if rows:
            db[JOURNAL].insert_many(rows, session=session)
        if announcement is not None:
            db[OUTBOX].insert_one({"document": announcement, "sent": False, "expiresAt": expires}, session=session)
        db[HEAD].replace_one({"_id": "directory"}, head, upsert=True, session=session)

    with db.client.start_session() as session:
        session.with_transaction(commit, write_concern=MAJORITY)
    return checkpoint


def invalidate(db, state):
    def reset(session):
        removed = db[STATE].delete_one({"_id": "directory", "token": state.get("token")}, session=session)
        if removed.deleted_count:
            db[HEAD].delete_one({"_id": "directory"}, session=session)
    with db.client.start_session() as session:
        session.with_transaction(reset, write_concern=MAJORITY)


def track(db):
    state = db[STATE].find_one({"_id": "directory"}) or {}
    options = {"resume_after": state["token"]} if state else {}
    changes = {}
    next_marker = 0
    try:
        with db.watch(PIPELINE, max_await_time_ms=500, **options) as stream:
            while stream.alive:
                if time.monotonic() >= next_marker:
                    db[MARKER].update_one({"_id": "pulse"}, {"$inc": {"count": 1}}, upsert=True)
                    next_marker = time.monotonic() + 10
                event = stream.try_next()
                if event is None:
                    continue
                op = event["operationType"]
                if op not in ("update", "replace", "insert", "delete"):
                    invalidate(db, state)
                    return
                name = event["ns"]["coll"]
                if name == MARKER:
                    state = commit_marker(db, state, event, changes)
                    changes.clear()
                else:
                    if not changes:
                        next_marker = 0
                    changes[name, event["documentKey"]["_id"]] = op == "delete"
    except OperationFailure as error:
        if error.code not in (260, 280, 286):  # InvalidResumeToken, fatal resume, history lost
            raise
        invalidate(db, state)
        LOG.warning("Starting a new directory generation after loss of stream continuity")


def publish_pending(db, client):
    row = db[OUTBOX].find_one({"sent": False}, sort=[("_id", 1)])
    if not row:
        return False
    payload = f'update {int(time.time())} {dumps({"document": row["document"]})}'
    receipt = client.publish(TOPIC, payload, qos=2, retain=False)
    if receipt.rc != mqtt.MQTT_ERR_SUCCESS:
        raise ConnectionError("Directory MQTT publication was not accepted")
    receipt.wait_for_publish(timeout=15)
    if not receipt.is_published():
        raise TimeoutError("Directory MQTT acknowledgement timed out")
    db[OUTBOX].update_one({"_id": row["_id"]}, {"$set": {"sent": True}})
    return True


def publish_outbox(db, client):
    """Drain queued revisions without a pause, then slow down on an empty outbox."""
    idle = 0.5
    while True:
        if not client.is_connected():
            # Paho reconnects in its network thread. No database reads while offline.
            time.sleep(0.5)
        elif publish_pending(db, client):
            idle = 0.5
        else:
            time.sleep(idle)
            idle = min(8, idle * 2)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("indexes", "roles", "track", "publish"))
    mode = parser.parse_args().mode
    logging.basicConfig(level=logging.INFO)
    with MongoClient(os.environ["CHANGE_STREAM_DB"]) as mongo:
        db = mongo.get_database("makerauth", read_preference=ReadPreference.PRIMARY,
                                read_concern=ReadConcern("majority"), write_concern=MAJORITY)
        if mode == "indexes":
            indexes(db)
            return
        if mode == "roles":
            install_roles(db)
            return
        if mode == "publish":
            client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
            client.max_queued_messages_set(1)
            if os.environ.get("MQTT_USER"):
                client.username_pw_set(os.environ["MQTT_USER"], os.environ.get("MQTT_PW"))
            client.connect(os.environ["MQTT_HOST"], int(os.environ.get("MQTT_PORT", 1883)), 60)
            client.loop_start()
        try:
            while True:
                try:
                    if mode == "track":
                        track(db)
                    else:
                        publish_outbox(db, client)
                except (PyMongoError, CheckpointChanged, OSError, RuntimeError) as error:
                    LOG.warning("Directory %s retry (%s)", mode, type(error).__name__)
                    time.sleep(2)
        finally:
            if mode == "publish":
                client.disconnect()
                client.loop_stop()


if __name__ == "__main__":
    main()
