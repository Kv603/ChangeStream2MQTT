#!/usr/bin/env python3
"""Forward MongoDB change-stream events to MQTT and selected events to Slack."""

import asyncio
import logging
import logging.handlers
import os
import sys
import time
from contextlib import ExitStack, closing

import aiohttp
import paho.mqtt.client as mqtt
import pymongo
from bson.json_util import dumps
from pymongo.errors import ConnectionFailure, CursorNotFound, PyMongoError

from collection_handlers import NotificationDependencies
from collection_handlers import checkins, rejections
from collection_handlers.common import (convert_to_eastern, normalize_epoch_ms,
                                        whole_duration)
from service_status import MongoStreamListener, StatusReporter


logger = logging.getLogger(__name__)
COLLECTION_HANDLERS = {
    "checkins": checkins.handle_change,
    "rejections": rejections.handle_change,
}
WATCH_RETRY_MAX_SECONDS = 30


def configure_logging():
    """Configure local or remote logging."""
    if os.environ.get("LOGHOST"):
        handler = logging.handlers.SysLogHandler(
            address=(os.environ["LOGHOST"], 514)
        )
        handler.setFormatter(logging.Formatter(
            f"%(asctime)s - %(levelname)s - {sys.argv[0]} %(message)s"
        ))
        logging.getLogger().setLevel(logging.WARNING)
        logging.getLogger().addHandler(handler)
    else:
        logging.basicConfig(stream=sys.stderr, level=logging.INFO)


async def notify_get():
    """Notify the optional legacy external service."""
    url = os.environ.get("REMOTE_GET_URL")
    if url:
        async with aiohttp.ClientSession() as session:
            async with session.get(url) as response:
                logger.info("Web Service said %s", await response.text())


async def push_to_slack(text, emoji):
    """Post a Slack webhook message, or safely skip an incomplete setup."""
    webhook_url = os.environ.get("SLACK_WEBHOOK_URL")
    channel = os.environ.get("SLACK_CHANNEL")
    missing = [name for name, value in (
        ("SLACK_WEBHOOK_URL", webhook_url), ("SLACK_CHANNEL", channel)
    ) if not value]
    if missing:
        logger.warning("Slack notification skipped; missing setting(s): %s",
                       ", ".join(missing))
        return False

    payload = {
        "channel": channel,
        "username": os.environ.get("SLACK_BOT_USERNAME", "DoorBoto"),
        "icon_emoji": emoji,
        "text": text,
    }
    try:
        async with aiohttp.ClientSession() as session:
            async with session.post(webhook_url, json=payload) as response:
                body = await response.text()
                if response.status >= 400:
                    logger.warning("Slack webhook returned HTTP %s: %s",
                                   response.status, body)
                    return False
    except (aiohttp.ClientError, asyncio.TimeoutError) as error:
        logger.error("Slack webhook request failed: %s", error)
        return False
    return True


def run_async(coroutine):
    """Run an asynchronous notification from the synchronous change stream."""
    return asyncio.run(coroutine)


def slack_user_for_member(database, member_id):
    result = database.slack_users.find_one({"member_id": member_id}, {"slack_id": 1})
    return f"<@{result['slack_id']}>" if result and result.get("slack_id") else ""


def handle_slack_change(database, collection, operation, document, now_ms=None, *, updated_fields=None):
    """Construct and send Slack messages for supported MongoDB changes."""
    now_ms = time.time() * 1000 if now_ms is None else now_ms
    if collection == "members" and operation in ("insert", "update", "replace"):
        if operation == "update" and "expirationTime" not in (updated_fields or {}):
            return False
        expiry = document.get("expirationTime")
        if (document.get("status") == "activeMember" and document.get("cardID")
                and expiry is not None and normalize_epoch_ms(expiry) > now_ms):
            expires = whole_duration(normalize_epoch_ms(expiry) - now_ms)
            slackuser = slack_user_for_member(database, document.get("_id"))
            name = " ".join(filter(None, [document.get("firstname", ""),
                                           document.get("lastname", ""), slackuser]))
            text = f"{document['status']} {name} now expires in {expires}"
            emoji = os.environ.get("SLACK_BOT_EMOJI_ACTIVEMEMBER", ":+1:")
            return run_async(push_to_slack(text, emoji))
    return False


def process_mongo_update(update_change, database, mqttclient):
    collection = update_change["ns"]["coll"]
    # The Ledger owns private conversation, consent, and outbox records. Never
    # forward or log their contents through the database-wide legacy bridge.
    if collection.startswith(("ledger_", "welcomepi_directory_")):
        return
    operation = update_change["operationType"]
    if collection in ("reservation_cache_revisions", "reservation_attendance_receipts"):
        return
    if collection == "audit_logs" and (update_change.get("fullDocument") or {}).get("resource_type") == "WelcomepiStation":
        return
    if collection == "welcomepi_stations":
        # Credential digests and grants never leave the database over MQTT.
        # Internal attendance guards serialize scans with admin mutations.
        changed = update_change.get("updateDescription", {}).get("updatedFields", {})
        if operation == "update" and set(changed) == {"attendance_guard"}:
            return
        station_id = update_change.get("documentKey", {}).get("_id")
        if station_id is not None and operation in ("insert", "update", "replace", "delete"):
            publish_to_mqtt(mqttclient, collection, "changed", dumps({"_id": station_id}))
        return
    has_full_document = "fullDocument" in update_change
    if has_full_document:
        document = update_change["fullDocument"]
    else:
        document = update_change.get("documentKey", update_change)

    # MQTT forwarding is the primary path. Queue the event before performing
    # any synchronous database lookups or awaiting external notifications.
    publish_to_mqtt(mqttclient, collection, operation, dumps(document))

    # updateLookup can return null when the document disappears before MongoDB
    # resolves it. The null event has already reached MQTT; it has no Slack
    # document to inspect.
    if document is None:
        return

    handler = COLLECTION_HANDLERS.get(collection)
    if handler:
        handler(database, operation, document, NotificationDependencies(
            push_to_slack=push_to_slack,
            notify_get=notify_get,
            run_async=run_async,
            now_ms=lambda: time.time() * 1000,
        ))
    if has_full_document:
        updated_fields = (update_change.get("updateDescription") or {}).get("updatedFields")
        handle_slack_change(database, collection, operation, document, updated_fields=updated_fields)


def publish_to_mqtt(mqttclient, collection, operation, document):
    # Defense at the publishing boundary also protects direct callers.
    if collection.startswith("ledger_"):
        return
    topic = f"{collection}/{operation}"
    result = mqttclient.publish(
        topic, f'{operation} {int(time.time())} {{"document": {document} }}', 2
    )
    if result[0] == 0:
        logger.info("%s to %s %s OK", operation, topic, document)
    else:
        logger.warning("%s to %s %s failed", operation, topic, document)


def read_changes(database, status):
    """Reopen the watch from its latest token after transient MongoDB errors."""
    resume_token = None
    retry_delay = 1
    while True:
        # A $match stage with updateLookup can cause resume-token errors.
        watch_options = {"full_document": "updateLookup"}
        if resume_token is not None:
            watch_options["resume_after"] = resume_token
        try:
            with database.watch([], **watch_options) as change_stream:
                resume_token = change_stream.resume_token
                while change_stream.alive:
                    change = change_stream.try_next()
                    # Empty batches can advance the token during idle periods.
                    resume_token = change_stream.resume_token
                    retry_delay = 1
                    if change is not None:
                        yield change
        except PyMongoError as error:
            status.mongodb_lost("watch_error")
            if not (isinstance(error, (ConnectionFailure, CursorNotFound))
                    or error.has_error_label("ResumableChangeStreamError")):
                raise
            logger.warning("MongoDB watch interrupted (%s). Retrying in %s seconds.",
                           type(error).__name__, retry_delay)
            time.sleep(retry_delay)
            retry_delay = min(retry_delay * 2, WATCH_RETRY_MAX_SECONDS)
        else:
            status.mongodb_lost("stream_closed")
            return


def main():
    configure_logging()
    mqttclient = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    status = StatusReporter(mqttclient, os.environ)
    if os.environ.get("MQTT_USER"):
        mqttclient.username_pw_set(os.environ["MQTT_USER"], os.environ.get("MQTT_PW"))

    with ExitStack() as cleanup:
        cleanup.callback(mqttclient.loop_stop)
        cleanup.callback(mqttclient.disconnect)
        mqttclient.connect(os.environ["MQTT_HOST"], int(os.environ.get("MQTT_PORT", 1883)), 60)
        status.start()
        cleanup.callback(status.close)
        mqttclient.loop_start()

        listener = MongoStreamListener(status, "makerauth")
        try:
            client = cleanup.enter_context(pymongo.MongoClient(
                os.environ["CHANGE_STREAM_DB"], event_listeners=[listener],
            ))
            client.admin.command("ping")
        except pymongo.errors.PyMongoError:
            status.mongodb_lost("startup_failed")
            raise

        database = client.makerauth
        with closing(read_changes(database, status)) as changes:
            for change in changes:
                status.record_change_received()
                if (change.get("ns") or {}).get("coll"):
                    process_mongo_update(change, database, status)


if __name__ == "__main__":
    main()
