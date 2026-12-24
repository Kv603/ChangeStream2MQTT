import asyncio
import os
import unittest
from datetime import datetime, timezone
from itertools import count
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, call, patch

import changestream2mqtt as app
from bson import ObjectId
from collection_handlers import NotificationDependencies
from collection_handlers import checkins, rejections
from collection_handlers.common import (SLACK_USER_CACHE_FILENAME,
                                        _reset_slack_user_cache,
                                        slack_user_for_card)


class LedgerExclusionTests(unittest.TestCase):
    def test_private_collections_never_reach_forwarding_or_notifications(self):
        for collection in ("ledger_context", "ledger_evidence", "ledger_outbox", "ledger_future_collection"):
            with self.subTest(collection=collection), patch.object(app, "publish_to_mqtt") as publish, patch.object(app, "handle_slack_change") as notify:
                app.process_mongo_update({"ns": {"coll": collection}, "operationType": "insert",
                    "fullDocument": {"private_message": "must not leave Mongo"}}, MagicMock(), MagicMock())
                publish.assert_not_called()
                notify.assert_not_called()

    def test_direct_publisher_does_not_log_or_publish_private_data(self):
        client = MagicMock()
        with patch.object(app, "logger") as logger:
            app.publish_to_mqtt(client, "ledger_context", "insert", "private conversation")
        client.publish.assert_not_called()
        logger.info.assert_not_called()
        logger.warning.assert_not_called()


class StationChanges(unittest.TestCase):
    def test_internal_records_and_station_grant_audits_stay_in_mongodb(self):
        for collection in ("reservation_cache_revisions", "reservation_attendance_receipts", "audit_logs"):
            event = {"ns": {"coll": collection}, "operationType": "insert",
                     "fullDocument": {"resource_type": "WelcomepiStation", "after_snapshot": {"grants": ["private"]}}}
            with patch.object(app, "publish_to_mqtt") as publish:
                app.process_mongo_update(event, None, None)
                publish.assert_not_called()

    def test_station_operations_publish_only_the_identifier(self):
        station = ObjectId()
        for operation in ("insert", "update", "replace", "delete"):
            event = {"ns": {"coll": "welcomepi_stations"}, "operationType": operation,
                     "documentKey": {"_id": station}, "fullDocument": {"token_digest": "hidden", "grants": ["private"]}}
            with patch.object(app, "publish_to_mqtt") as publish:
                app.process_mongo_update(event, None, None)
                self.assertEqual(publish.call_args.args[1:3], ("welcomepi_stations", "changed"))
                self.assertEqual(app.dumps({"_id": station}), publish.call_args.args[3])
                event["operationType"] = "update"
                event["updateDescription"] = {"updatedFields": {"attendance_guard": 1}}
                app.process_mongo_update(event, None, None)
                self.assertEqual(publish.call_count, 1)


def dependencies(now_ms=1_800_000_000_000):
    """Return synchronous test doubles for handler transports."""
    push = AsyncMock(return_value=True)
    get = AsyncMock(return_value=None)
    run = MagicMock(side_effect=lambda coroutine: coroutine.close())
    return NotificationDependencies(push, get, run, lambda: now_ms), push, get, run


class CollectionHandlerTests(unittest.TestCase):
    def setUp(self):
        self.cache_environment = patch.dict(os.environ, {"CACHEDIR": ""})
        self.cache_environment.start()
        self.addCleanup(self.cache_environment.stop)
        _reset_slack_user_cache()
        self.addCleanup(_reset_slack_user_cache)
        self.database = MagicMock()
        self.member_id = ObjectId("507f1f77bcf86cd799439011")
        self.database.cards.find_one.return_value = {"member_id": self.member_id}
        self.database.slack_users.find_one.return_value = {"slack_id": "U123"}

    def test_rejection_message_includes_mention_and_expiry(self):
        now_ms = 1_800_000_000_000
        document = {
            "uid": "CARD", "validity": "Expired", "where": "front-door",
            "holder": "Chris", "timeOf": datetime(2026, 1, 1, tzinfo=timezone.utc),
            "expiry": now_ms - (4 * 24 * 60 * 60 * 1000),
        }
        deps, push, _, run = dependencies(now_ms)
        rejections.handle_change(self.database, "insert", document, deps)
        self.assertIn("rejected Expired Chris <@U123>", push.call_args.args[0])
        self.assertIn("(expired 4 days ago)", push.call_args.args[0])
        self.assertEqual(push.call_args.args[1], ":octagonal_sign:")
        run.assert_called_once()

    def test_checkin_message_mention_emoji_and_legacy_get(self):
        document = {
            "_id": ObjectId("6a877dcca7507a33669a8051"),
            "uid": "1A78FCA0", "validity": "activeMember",
            "where": "doorboto32", "holder": "Kevin Kadow",
            "timeOf": datetime(2026, 8, 20, 22, 21, 0, 808000,
                               tzinfo=timezone.utc),
        }
        deps, push, notify_get, run = dependencies()
        with patch.dict(os.environ, {"SLACK_BOT_EMOJI_CHECKINS": ":key:"}):
            checkins.handle_change(self.database, "insert", document, deps)
        self.assertIn("granted access to activeMember Kevin Kadow <@U123>",
                      push.call_args.args[0])
        self.assertEqual(push.call_args.args[1], ":key:")
        notify_get.assert_called_once_with()
        self.assertEqual(run.call_count, 2)

    def test_abbreviated_checkin_sends_available_name_and_time(self):
        document = {
            "_id": ObjectId("6a88b8f70f679761b73a6514"),
            "name": "David Ward",
            "time": 1_787_345_143_902,
        }
        deps, push, notify_get, run = dependencies()

        checkins.handle_change(self.database, "insert", document, deps)

        push.assert_called_once()
        text = push.call_args.args[0]
        self.assertIn("Access granted to David Ward", text)
        self.assertIn("2026-08-21", text)
        self.database.cards.find_one.assert_not_called()
        self.database.slack_users.find_one.assert_not_called()
        notify_get.assert_called_once_with()
        self.assertEqual(run.call_count, 2)

    def test_repeated_identity_uses_ram_cache_without_requerying_database(self):
        identity = {
            "holder": "Kevin Kadow", "name": "Kevin", "uid": "1a78fca0",
        }
        first_mention = slack_user_for_card(self.database, identity)
        second_mention = slack_user_for_card(self.database, identity)

        self.assertEqual(first_mention, "<@U123>")
        self.assertEqual(second_mention, "<@U123>")
        self.database.cards.find_one.assert_called_once_with(
            {"uid": {"$in": ["1a78fca0", "1A78FCA0"]}}, {"member_id": 1}
        )
        self.database.slack_users.find_one.assert_called_once_with(
            {"member_id": {"$in": [self.member_id, str(self.member_id)]}},
            {"slack_id": 1},
        )
        self.database.__getitem__.assert_not_called()
        self.database.members.find_one.assert_not_called()

    def test_different_present_field_combinations_use_distinct_cache_keys(self):
        slack_user_for_card(self.database,
                            {"holder": "Kevin Kadow", "uid": "CARD"})
        slack_user_for_card(self.database, {"name": "Kevin", "uid": "CARD"})
        slack_user_for_card(self.database, {"uid": "CARD"})

        self.assertEqual(self.database.cards.find_one.call_count, 3)
        self.assertEqual(self.database.slack_users.find_one.call_count, 3)

    def test_cached_identity_is_persisted_and_loaded_from_cachedir(self):
        identity = {"holder": "Kevin Kadow", "uid": "1A78FCA0"}
        cache_dir = Path(__file__).resolve().parent / ".test_slack_user_cache"
        cache_file = cache_dir / SLACK_USER_CACHE_FILENAME
        cache_dir.mkdir(exist_ok=True)
        cache_file.unlink(missing_ok=True)
        try:
            with patch.dict(os.environ, {"CACHEDIR": str(cache_dir)}):
                _reset_slack_user_cache()
                self.assertEqual(slack_user_for_card(self.database, identity),
                                 "<@U123>")
                self.assertTrue(cache_file.is_file())

                _reset_slack_user_cache()
                fresh_database = MagicMock()
                self.assertEqual(slack_user_for_card(fresh_database, identity),
                                 "<@U123>")
                fresh_database.cards.find_one.assert_not_called()
                fresh_database.slack_users.find_one.assert_not_called()
        finally:
            _reset_slack_user_cache()
            cache_file.unlink(missing_ok=True)
            cache_dir.rmdir()

    def test_invalid_disk_cache_is_renamed_and_lookup_continues(self):
        identity = {"holder": "Kevin Kadow", "uid": "1A78FCA0"}
        cache_dir = Path(__file__).resolve().parent / ".test_slack_user_cache"
        cache_file = cache_dir / SLACK_USER_CACHE_FILENAME
        bad_file = cache_dir / f"{SLACK_USER_CACHE_FILENAME}.bad"
        cache_dir.mkdir(exist_ok=True)
        try:
            invalid_payloads = (
                "[]",
                "null",
                "{not valid json",
                '{"version": 1, "entries": ['
                '{"identity": {"holder": "Kevin Kadow", '
                '"uid": "1A78FCA0"}, "slack_user": "<@BAD>"}, null]}',
            )
            for invalid_payload in invalid_payloads:
                with self.subTest(payload=invalid_payload):
                    _reset_slack_user_cache()
                    cache_file.unlink(missing_ok=True)
                    bad_file.unlink(missing_ok=True)
                    cache_file.write_text(invalid_payload, encoding="utf-8")
                    with patch.dict(os.environ, {"CACHEDIR": str(cache_dir)}), \
                            self.assertLogs(
                                "collection_handlers.common", level="WARNING"
                            ) as logs:
                        mention = slack_user_for_card(self.database, identity)

                    self.assertEqual(mention, "<@U123>")
                    self.assertTrue(bad_file.is_file())
                    self.assertTrue(cache_file.is_file())
                    self.assertIn("renamed it", logs.output[0])
        finally:
            _reset_slack_user_cache()
            cache_file.unlink(missing_ok=True)
            for quarantined_file in cache_dir.glob(
                    f"{SLACK_USER_CACHE_FILENAME}*.bad"):
                quarantined_file.unlink()
            cache_dir.rmdir()

    def test_card_lookup_returns_empty_when_card_or_slack_mapping_is_missing(self):
        self.database.cards.find_one.return_value = None
        self.assertEqual(slack_user_for_card(self.database, "CARD"), "")
        self.database.slack_users.find_one.assert_not_called()

        self.database.cards.find_one.return_value = {"member_id": self.member_id}
        self.database.slack_users.find_one.return_value = None
        self.assertEqual(slack_user_for_card(self.database, "CARD"), "")

    def test_non_insert_operations_have_no_side_effects(self):
        for handler in (checkins.handle_change, rejections.handle_change):
            deps, push, notify_get, run = dependencies()
            handler(self.database, "update", {"holder": "Chris"}, deps)
            push.assert_not_called()
            notify_get.assert_not_called()
            run.assert_not_called()


class SlackChangeTests(unittest.TestCase):
    def setUp(self):
        self.database = MagicMock()

    def test_active_member_uses_whole_future_duration(self):
        now_ms = 1_800_000_000_000
        self.database.slack_users.find_one.return_value = {"slack_id": "U456"}
        document = {
            "_id": "member", "status": "activeMember", "cardID": "CARD",
            "firstname": "Ada", "lastname": "Lovelace",
            "expirationTime": now_ms + (22 * 24 * 60 * 60 * 1000),
        }
        change = {
            "ns": {"coll": "members"}, "operationType": "update", "fullDocument": document,
            "updateDescription": {"updatedFields": {
                "expirationTime": document["expirationTime"], "firstname": "Ada",
            }},
        }
        with patch.object(app.time, "time", return_value=now_ms / 1000), \
                patch.object(app, "publish_to_mqtt"), \
                patch.object(app, "push_to_slack", new=AsyncMock(return_value=True)) as push:
            app.process_mongo_update(change, self.database, None)
        push.assert_awaited_once()
        self.assertIn("expires in 3 weeks", push.await_args.args[0])
        self.assertIn("<@U456>", push.await_args.args[0])

    def test_missing_slack_settings_skips_request(self):
        with patch.dict(os.environ, {}, clear=True), \
                self.assertLogs(app.logger, level="WARNING") as logs:
            result = app.run_async(app.push_to_slack("message", ":robot_face:"))
        self.assertFalse(result)
        self.assertIn("SLACK_WEBHOOK_URL, SLACK_CHANNEL", logs.output[0])

    def test_total_slack_timeout_is_logged_and_does_not_escape(self):
        class TimeoutRequest:
            async def __aenter__(self):
                raise asyncio.TimeoutError("total request timeout")

            async def __aexit__(self, *_):
                return False

        class TimeoutSession:
            async def __aenter__(self):
                return self

            async def __aexit__(self, *_):
                return False

            def post(self, *_args, **_kwargs):
                return TimeoutRequest()

        settings = {
            "SLACK_WEBHOOK_URL": "https://hooks.slack.test/example",
            "SLACK_CHANNEL": "#test",
        }
        with patch.dict(os.environ, settings), \
                patch.object(app.aiohttp, "ClientSession",
                             return_value=TimeoutSession()), \
                self.assertLogs(app.logger, level="ERROR") as logs:
            result = app.run_async(app.push_to_slack("message", ":robot_face:"))

        self.assertFalse(result)
        self.assertIn("total request timeout", logs.output[0])

    def test_duration_and_eastern_time_helpers(self):
        self.assertEqual(app.whole_duration(345_678_900), "4 days")
        rendered = app.convert_to_eastern(datetime(2026, 8, 18, 23, 12,
                                                   tzinfo=timezone.utc))
        self.assertEqual(rendered, "2026-08-18 07:12:00 PM EDT")


class FakeChangeStream:
    def __init__(self, *polls, resume_token=None):
        self._polls = iter(polls)
        self.resume_token = resume_token
        self.alive = True

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        self.alive = False

    def try_next(self):
        try:
            poll = next(self._polls)
        except StopIteration:
            self.alive = False
            return None
        if isinstance(poll, Exception):
            raise poll
        change, self.resume_token = poll
        return change


class DispatcherTests(unittest.TestCase):
    def setUp(self):
        self.database = MagicMock()
        self.mqtt = MagicMock()
        self.mqtt.publish.return_value = (0,)

    def change(self, collection="checkins", operation="insert"):
        return {"ns": {"coll": collection}, "operationType": operation,
                "fullDocument": {"uid": "CARD", "holder": None}}

    def test_registered_handler_runs_after_one_generic_publish(self):
        order = []
        self.mqtt.publish.side_effect = lambda *_args: order.append("mqtt") or (0,)
        handler = MagicMock(side_effect=lambda *_args: order.append("handler"))
        with patch.dict(app.COLLECTION_HANDLERS, {"checkins": handler}, clear=True):
            app.process_mongo_update(self.change(), self.database, self.mqtt)
        handler.assert_called_once()
        self.mqtt.publish.assert_called_once()
        self.assertEqual(self.mqtt.publish.call_args.args[0], "checkins/insert")
        self.assertEqual(order, ["mqtt", "handler"])

    def test_unknown_collection_publishes_before_generic_slack_handling(self):
        order = []
        self.mqtt.publish.side_effect = lambda *_args: order.append("mqtt") or (0,)
        with patch.object(
            app, "handle_slack_change",
            side_effect=lambda *_args, **_kwargs: order.append("slack"),
        ) as slack:
            app.process_mongo_update(self.change("widgets"), self.database, self.mqtt)
        slack.assert_called_once()
        self.mqtt.publish.assert_called_once()
        self.assertEqual(self.mqtt.publish.call_args.args[0], "widgets/insert")
        self.assertEqual(order, ["mqtt", "slack"])

    def test_member_updates_without_expiration_change_only_publish_to_mqtt(self):
        for metadata in (
            {},
            {"updateDescription": {"updatedFields": {"firstname": "Ada"}}},
            {"updateDescription": {"updatedFields": {}, "removedFields": ["expirationTime"]}},
        ):
            change = self.change("members", "update")
            change.update(metadata)
            change["fullDocument"].update(status="activeMember", cardID="CARD",
                                          expirationTime=4_102_444_800_000)
            self.mqtt.publish.reset_mock()
            with self.subTest(metadata=metadata), patch.object(app, "push_to_slack") as push, \
                    patch.object(app, "normalize_epoch_ms") as normalize:
                app.process_mongo_update(change, self.database, self.mqtt)
                self.mqtt.publish.assert_called_once()
                self.assertEqual(self.mqtt.publish.call_args.args[0], "members/update")
                normalize.assert_not_called()
                self.database.slack_users.find_one.assert_not_called()
                push.assert_not_called()

    def test_null_update_lookup_publishes_to_mqtt_and_skips_slack(self):
        change = {
            "ns": {"coll": "members"},
            "operationType": "update",
            "fullDocument": None,
        }
        with patch.object(app, "handle_slack_change") as slack:
            app.process_mongo_update(change, self.database, self.mqtt)

        self.mqtt.publish.assert_called_once()
        self.assertEqual(self.mqtt.publish.call_args.args[0], "members/update")
        self.assertIn('"document": null', self.mqtt.publish.call_args.args[1])
        slack.assert_not_called()

    def test_unsupported_operation_still_publishes_exactly_once(self):
        with patch.object(checkins, "handle_change") as handler:
            # Registry values are captured at import time, so replace the entry.
            with patch.dict(app.COLLECTION_HANDLERS,
                            {"checkins": handler}, clear=True):
                app.process_mongo_update(self.change(operation="delete"),
                                         self.database, self.mqtt)
        handler.assert_called_once()
        self.mqtt.publish.assert_called_once()

    def test_delete_without_full_document_is_dispatched_and_published(self):
        handler = MagicMock()
        change = {"ns": {"coll": "checkins"}, "operationType": "delete",
                  "documentKey": {"_id": "gone"}}
        with patch.dict(app.COLLECTION_HANDLERS,
                        {"checkins": handler}, clear=True):
            app.process_mongo_update(change, self.database, self.mqtt)
        self.assertEqual(handler.call_args.args[2], {"_id": "gone"})
        self.mqtt.publish.assert_called_once()

    def test_main_skips_ledger_events_with_unfiltered_update_lookup(self):
        normal_change = self.change("widgets", operation="update")
        normal_change["fullDocument"] = None
        watch = self.database.watch
        watch.return_value = FakeChangeStream(
            (self.change("ledger_entries"), {"_data": "ledger"}),
            (normal_change, {"_data": "normal"}),
        )
        packet_ids = count(1)
        success = SimpleNamespace(is_failure=False)
        self.mqtt.is_connected.return_value = True
        self.mqtt.loop_start.side_effect = lambda: self.mqtt.on_connect(
            self.mqtt, None, None, success, None,
        )

        def publish(_topic, _payload, _qos, *, retain):
            info = app.mqtt.MQTTMessageInfo(next(packet_ids))
            self.mqtt.on_publish(self.mqtt, None, info.mid, success, None)
            return info

        self.mqtt.publish.side_effect = publish
        settings = {"MQTT_HOST": "broker", "CHANGE_STREAM_DB": "mongodb://database"}
        with (
            patch.dict(os.environ, settings, clear=True),
            patch.object(app, "configure_logging"),
            patch.object(app.mqtt, "Client", return_value=self.mqtt),
            patch.object(app.pymongo, "MongoClient") as mongo_client,
            patch.object(app, "handle_slack_change") as slack,
        ):
            client = mongo_client.return_value
            client.__enter__.return_value = client
            client.makerauth = self.database
            app.main()

        watch.assert_called_once_with([], full_document="updateLookup")
        listener, = mongo_client.call_args.kwargs["event_listeners"]
        self.assertIsInstance(listener, app.MongoStreamListener)
        change, = [call for call in self.mqtt.publish.call_args_list
                   if not call.kwargs["retain"]]
        topic, payload, qos = change.args
        self.assertEqual(topic, "widgets/update")
        self.assertEqual(qos, 2)
        self.assertIn('"document": null', payload)
        self.assertTrue(any(call.args[0] == "ChangeStream2MQTT/status/mqtt"
                            and '"event": "shutdown"' in call.args[1]
                            for call in self.mqtt.publish.call_args_list))
        slack.assert_not_called()

    def test_main_recovers_after_pymongo_cannot_find_a_primary(self):
        failure = app.pymongo.errors.ServerSelectionTimeoutError("no primary")
        before = self.change("widgets", operation="insert")
        after = self.change("widgets", operation="update")
        idle_token = {"_data": "idle high-water mark"}
        original = FakeChangeStream(
            (before, {"_data": "first change"}), (None, idle_token), failure,
        )
        reopened = FakeChangeStream((after, {"_data": "second change"}))
        watch = self.database.watch
        watch.side_effect = [original, failure, reopened]
        settings = {"MQTT_HOST": "broker", "CHANGE_STREAM_DB": "mongodb://database"}
        with (
            patch.dict(os.environ, settings, clear=True),
            patch.object(app, "configure_logging"),
            patch.object(app.mqtt, "Client", return_value=self.mqtt),
            patch.object(app.pymongo, "MongoClient") as mongo_client,
            patch.object(app, "StatusReporter") as reporter,
            patch.object(app, "process_mongo_update") as process_change,
            patch.object(app.time, "sleep") as sleep,
            self.assertLogs(app.logger, "WARNING") as logs,
        ):
            client = mongo_client.return_value
            client.__enter__.return_value = client
            client.makerauth = self.database
            app.main()

        self.assertEqual(watch.call_args_list, [
            call([], full_document="updateLookup"),
            call([], full_document="updateLookup", resume_after=idle_token),
            call([], full_document="updateLookup", resume_after=idle_token),
        ])
        self.assertEqual(sleep.call_args_list, [call(1), call(2)])
        self.assertTrue(all("ServerSelectionTimeoutError" in log for log in logs.output))
        self.assertFalse(original.alive)
        self.assertEqual(process_change.call_args_list, [
            call(before, self.database, reporter.return_value),
            call(after, self.database, reporter.return_value),
        ])
        self.assertEqual(reporter.return_value.record_change_received.call_count, 2)
        self.assertEqual(reporter.return_value.mongodb_lost.call_args_list, [
            call("watch_error"), call("watch_error"), call("stream_closed"),
        ])
        reporter.return_value.close.assert_called_once()
        client.__exit__.assert_called_once()
        self.mqtt.disconnect.assert_called_once()
        self.mqtt.loop_stop.assert_called_once()

    def test_watch_caps_backoff_and_resumes_from_initial_token(self):
        failure = app.pymongo.errors.ServerSelectionTimeoutError("no primary")
        token = {"_data": "initial batch"}
        self.database.watch.side_effect = [
            FakeChangeStream(failure, resume_token=token),
            *([failure] * 6),
            FakeChangeStream(),
        ]
        with patch.object(app.time, "sleep") as sleep, self.assertLogs(app.logger, "WARNING"):
            self.assertEqual(list(app.read_changes(self.database, MagicMock())), [])

        self.assertEqual(sleep.call_args_list, [call(seconds) for seconds in (1, 2, 4, 8, 16, 30, 30)])
        self.assertEqual(self.database.watch.call_args_list, [
            call([], full_document="updateLookup"),
            *([call([], full_document="updateLookup", resume_after=token)] * 7),
        ])

    def test_watch_surfaces_expired_resume_token(self):
        failure = app.pymongo.errors.OperationFailure("change stream history lost", code=286)
        status = MagicMock()
        token = {"_data": "expired"}
        self.database.watch.side_effect = [
            FakeChangeStream(app.pymongo.errors.AutoReconnect(), resume_token=token),
            failure,
        ]
        with patch.object(app.time, "sleep") as sleep, self.assertLogs(app.logger, "WARNING"):
            with self.assertRaises(app.pymongo.errors.OperationFailure) as raised:
                list(app.read_changes(self.database, status))

        self.assertIs(raised.exception, failure)
        sleep.assert_called_once_with(1)
        self.assertEqual(self.database.watch.call_args_list, [
            call([], full_document="updateLookup"),
            call([], full_document="updateLookup", resume_after=token),
        ])
        self.assertEqual(status.mongodb_lost.call_args_list, [call("watch_error")] * 2)


if __name__ == "__main__":
    unittest.main()
