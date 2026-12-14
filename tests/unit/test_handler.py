import gzip
import json
from datetime import UTC, datetime

import pytest
from conftest import FakeS3, query_of

from twitch_trends.collector.handler import (
    METRIC_NAME,
    METRIC_NAMESPACE,
    WATCHLIST_METRIC_NAME,
    run,
)
from twitch_trends.common.storage import WATCHLIST_KEY
from twitch_trends.common.twitch_client import TwitchAPIError, TwitchClient

NOW = datetime(2026, 11, 2, 15, 0, 0, tzinfo=UTC)
WATCHLIST = {"generated_dt": "2026-11-02", "game_ids": ["111", "222"]}


class FakeCloudWatch:
    def __init__(self) -> None:
        self.metrics: list[dict] = []

    def put_metric_data(self, **kwargs) -> None:
        self.metrics.append(kwargs)


def run_with(fake_twitch, s3, cloudwatch) -> dict:
    client = TwitchClient("id", "secret", transport=fake_twitch, sleep=fake_twitch.sleep)
    return run(client, s3, cloudwatch, "the-bucket", NOW)


def saved_snapshot(s3: FakeS3) -> dict:
    return json.loads(gzip.decompress(s3.puts[0]["Body"]))


def test_saves_snapshot_to_partitioned_key_and_publishes_metric(fake_twitch):
    fake_twitch.queue_page([900, 800])
    s3, cloudwatch = FakeS3(), FakeCloudWatch()

    summary = run_with(fake_twitch, s3, cloudwatch)

    saved = s3.puts[0]
    assert saved["Bucket"] == "the-bucket"
    assert saved["Key"] == "raw/streams/dt=2026-11-02/hour=15/20261102T150000Z.json.gz"
    assert saved_snapshot(s3)["stream_count"] == 2
    assert summary["stream_count"] == 2

    metric = cloudwatch.metrics[0]
    assert metric["Namespace"] == METRIC_NAMESPACE
    assert metric["MetricData"][0]["MetricName"] == METRIC_NAME
    assert metric["MetricData"][0]["Value"] == 2


def test_without_a_watchlist_it_still_collects_top_streams(fake_twitch):
    fake_twitch.queue_page([900])
    s3 = FakeS3()

    run_with(fake_twitch, s3, FakeCloudWatch())

    assert saved_snapshot(s3)["watchlist"] is None
    assert len(fake_twitch.api_requests) == 1


def test_with_a_watchlist_it_also_counts_those_games(fake_twitch):
    fake_twitch.queue_page([900])  # top streams
    fake_twitch.queue_page([3, 0])  # watchlist streams, tiny ones included
    s3, cloudwatch = FakeS3({WATCHLIST_KEY: json.dumps(WATCHLIST).encode()}), FakeCloudWatch()

    summary = run_with(fake_twitch, s3, cloudwatch)

    watchlist = saved_snapshot(s3)["watchlist"]
    assert watchlist["generated_dt"] == "2026-11-02"
    assert watchlist["stream_count"] == 2
    assert query_of(fake_twitch.api_requests[1])["game_id"] == ["111", "222"]
    assert summary["watchlist_streams"] == 2
    metrics = {m["MetricName"]: m["Value"] for m in cloudwatch.metrics[0]["MetricData"]}
    assert metrics == {METRIC_NAME: 1, WATCHLIST_METRIC_NAME: 2}


def test_empty_response_fails_and_saves_nothing(fake_twitch):
    fake_twitch.api_responses.append((200, b'{"data":[],"pagination":{}}'))
    s3, cloudwatch = FakeS3(), FakeCloudWatch()

    with pytest.raises(RuntimeError):
        run_with(fake_twitch, s3, cloudwatch)

    assert s3.puts == []
    assert cloudwatch.metrics == []


def test_twitch_outage_saves_nothing_and_publishes_no_metric(fake_twitch):
    # Unavailable on the first try and every retry.
    fake_twitch.api_responses.extend([(503, b"unavailable")] * 4)
    s3, cloudwatch = FakeS3(), FakeCloudWatch()

    with pytest.raises(TwitchAPIError):
        run_with(fake_twitch, s3, cloudwatch)

    assert s3.puts == []
    assert cloudwatch.metrics == []
