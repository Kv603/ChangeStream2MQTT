"""Run with python test_directory_replica.py mongodb://localhost:27017/?replicaSet=rs0."""
import sys
import unittest
from uuid import uuid4
from unittest.mock import Mock, patch

from bson import ObjectId, json_util
from pymongo import MongoClient
from pymongo.collection import Collection
from pymongo.errors import AutoReconnect
from pymongo.write_concern import WriteConcern
from pymongo.read_concern import ReadConcern

import directory_sync as sync


class StopTracker(Exception):
    pass


class Restart(unittest.TestCase):
    uri = None

    def setUp(self):
        if not self.uri:
            self.skipTest("run test_directory_replica.py with a disposable replica set URI")
        client = MongoClient(self.uri, serverSelectionTimeoutMS=5000)
        self.addCleanup(client.close)
        self.db = client.get_database("welcomepi_test_" + uuid4().hex,
            write_concern=WriteConcern("majority"), read_concern=ReadConcern("majority"))
        self.addCleanup(client.drop_database, self.db.name)
        sync.indexes(self.db)

    def consume_through_marker(self):
        commit = sync.commit_marker

        def checkpoint(*args):
            commit(*args)
            raise StopTracker()

        with patch.object(sync, "commit_marker", side_effect=checkpoint), self.assertRaises(StopTracker):
            sync.track(self.db)
        return self.db[sync.HEAD].find_one()

    def test_metadata_role_only_reads_the_two_public_collections(self):
        sync.install_roles(self.db)
        sync.install_roles(self.db)
        role, = self.db.command("rolesInfo", "welcomepiDirectoryReader", showPrivileges=True)["roles"]
        self.assertEqual(role["roles"], [])
        self.assertEqual({(grant["resource"]["collection"], tuple(grant["actions"])) for grant in role["privileges"]},
                         {(sync.HEAD, ("find",)), (sync.JOURNAL, ("find",))})

    def test_concurrent_assignment_restart_replay_and_history_loss(self):
        old, new, card = ObjectId(), ObjectId(), ObjectId()
        self.db.members.insert_one({"_id": old, "status": "activeMember"})
        self.db.cards.insert_one({"_id": card, "uid": "AB", "member_id": old})
        first = self.consume_through_marker()
        self.assertEqual(first["revision"], 0)
        initial = Mock()
        initial.publish.return_value.rc = 0
        self.assertTrue(sync.publish_pending(self.db, initial))
        self.assertEqual(json_util.loads(initial.publish.call_args.args[1].split(" ", 2)[2])["document"],
                         {"generation": first["generation"], "after": 0, "revision": 0})
        with self.db.client.start_session() as session:
            with session.start_transaction():
                self.db.members.insert_one({"_id": new, "firstname": "Example", "otp_secret": "excluded"}, session=session)
                self.db.members.delete_one({"_id": old}, session=session)
                self.db.cards.update_one({"_id": card}, {"$set": {"member_id": new}}, session=session)
        # No publisher was running. The restarted tracker resumes the old stream.
        head = self.consume_through_marker()
        self.assertEqual((head["generation"], head["revision"]), (first["generation"], 3))
        rows = list(self.db[sync.JOURNAL].find().sort("revision", 1))
        self.assertEqual([r["revision"] for r in rows], [1, 2, 3])
        self.assertEqual({r["id"] for r in rows if r["deleted"]}, {old})
        self.assertEqual(self.db[sync.STATE].find_one()["snapshotTime"], head["snapshotTime"])

        client = Mock()
        receipt = client.publish.return_value
        receipt.rc = 0
        receipt.is_published.return_value = False
        with self.assertRaises(TimeoutError):
            sync.publish_pending(self.db, client)
        self.assertEqual(self.db[sync.OUTBOX].count_documents({"sent": False}), 1)
        receipt.is_published.return_value = True
        with patch.object(Collection, "update_one", side_effect=AutoReconnect("lost after PUBCOMP")):
            with self.assertRaises(AutoReconnect):
                sync.publish_pending(self.db, client)
        self.assertEqual(self.db[sync.OUTBOX].count_documents({"sent": False}), 1)
        self.assertTrue(sync.publish_pending(self.db, client))
        # A restart after durable acknowledgement cannot requeue the old revision.
        self.assertFalse(sync.publish_pending(self.db, client))
        for call in client.publish.call_args_list:
            topic, payload = call.args
            self.assertEqual((topic, call.kwargs), (sync.TOPIC, {"qos": 2, "retain": False}))
            operation, _, body = payload.split(" ", 2)
            self.assertEqual(operation, "update")
            batch = json_util.loads(body)["document"]
            self.assertEqual((batch["after"], batch["revision"]), (0, 3))
            records = {item["id"]: item["record"] for item in batch["changes"]}
            self.assertEqual(records[card]["member_id"], new)
            self.assertIsNone(records[old])
            self.assertNotIn("otp_secret", records[new])
        later = self.consume_through_marker()
        self.assertEqual(later["revision"], 3)
        self.assertGreater(later["snapshotTime"], head["snapshotTime"])
        self.db.members.drop()
        sync.track(self.db)
        self.assertIsNone(self.db[sync.HEAD].find_one())
        reset = self.consume_through_marker()
        self.assertNotEqual(reset["generation"], first["generation"])
        self.assertEqual(reset["revision"], 0)


if __name__ == "__main__":
    Restart.uri = sys.argv.pop(1)
    unittest.main()
