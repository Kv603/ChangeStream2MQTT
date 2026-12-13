import unittest
from unittest.mock import MagicMock, call, patch

from bson import ObjectId
from bson.timestamp import Timestamp
from pymongo.errors import OperationFailure

import changestream2mqtt as legacy
import directory_sync as sync


def pending_packets(client):
    # Inspect Paho's queued wire fields after it performs its own UTF-8 encoding.
    return [(packet._topic, packet.payload, packet.qos, packet.retain)
            for packet in client._out_messages.values()]


class WireCompatibility(unittest.TestCase):
    def test_publisher_backs_off_only_when_empty_and_drains_without_waiting(self):
        client, db = MagicMock(), MagicMock()
        client.is_connected.side_effect = [False] + [True] * 9 + [KeyboardInterrupt]
        results = [False] * 6 + [True, True, False]
        with patch.object(sync, "publish_pending", side_effect=results) as publish, \
                patch.object(sync.time, "sleep") as sleep, self.assertRaises(KeyboardInterrupt):
            sync.publish_outbox(db, client)
        self.assertEqual(publish.call_args_list, [call(db, client)] * len(results))
        # The first wait is offline. Two consecutive deliveries reset the idle interval.
        self.assertEqual(sleep.call_args_list, [call(s) for s in (0.5, 0.5, 1, 2, 4, 8, 8, 0.5)])

    @patch("time.time", return_value=1700000000.9)
    def test_one_exact_legacy_publication_per_source_change_and_none_on_journal_replay(self, clock):
        client = legacy.mqtt.Client(legacy.mqtt.CallbackAPIVersion.VERSION2)
        reporter = legacy.StatusReporter(client, {"MQTT_HOST": "localhost"}, wall_clock=clock)
        key = ObjectId("507f1f77bcf86cd799439011")
        key_bytes = b'{"_id": {"$oid": "507f1f77bcf86cd799439011"}}'
        document = {"_id": key, "name": "Ren\u00e9"}
        full_bytes = br'{"_id": {"$oid": "507f1f77bcf86cd799439011"}, "name": "Ren\u00e9"}'
        for name in ("members", "cards"):
            for op, fields, expected in (
                    ("insert", {"fullDocument": document}, full_bytes),
                    ("update", {"fullDocument": document}, full_bytes),
                    ("replace", {"fullDocument": document}, full_bytes),
                    ("delete", {}, key_bytes),
                    ("update", {"fullDocument": None}, b"null")):
                with self.subTest(name=name, operation=op, document=expected):
                    event = {"ns": {"coll": name}, "operationType": op, "documentKey": {"_id": key}, **fields}
                    offset = len(pending_packets(client))
                    legacy.process_mongo_update(event, MagicMock(), reporter)
                    before = [((name + "/" + op).encode(),
                               op.encode() + b' 1700000000 {"document": ' + expected + b' }', 2, False)]
                    self.assertEqual(pending_packets(client)[offset:], before)
                    for internal in (sync.MARKER, sync.HEAD, sync.STATE, sync.JOURNAL, sync.OUTBOX):
                        legacy.process_mongo_update({**event, "ns": {"coll": internal}}, None, reporter)
                    db, publisher = MagicMock(), MagicMock()
                    publisher.publish.return_value.rc = 0
                    db[sync.OUTBOX].find_one.return_value = {"_id": key, "document": {"revision": 1}}
                    for _ in range(2):
                        sync.publish_pending(db, publisher)
                    self.assertEqual(pending_packets(client)[offset:], before)
                    self.assertEqual([p.args[0] for p in publisher.publish.call_args_list], [sync.TOPIC] * 2)

    def test_history_loss_invalidates_the_persisted_generation(self):
        db = MagicMock()
        state = {"_id": "directory", "token": {"_data": "old"}, "generation": "old"}
        db[sync.STATE].find_one.return_value = state
        db.watch.side_effect = OperationFailure("history lost", 286)
        with patch.object(sync, "invalidate") as invalidate:
            sync.track(db)
        invalidate.assert_called_once_with(db, state)
        self.assertEqual(db.watch.call_args.kwargs["resume_after"], state["token"])

    def test_quiet_checkpoint_uses_source_time_without_incrementing_revision(self):
        db = MagicMock()
        state = {"generation": "g", "revision": 4, "token": {"_data": "old"}}
        state = sync.commit_marker(db, state, {"_id": {"_data": "new"}, "clusterTime": Timestamp(100, 11)}, {})
        self.assertEqual((state["revision"], state["snapshotTime"], state["token"]), (4, [100, 11], {"_data": "new"}))
        db[sync.OUTBOX].insert_one.assert_not_called()
