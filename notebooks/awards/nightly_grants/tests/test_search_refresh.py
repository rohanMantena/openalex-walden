"""A slow search refresh must not end the night, and an endless one still must (12 Dec 2026: two attempts died on one timed-out
refresh). Offline: a fake client that retries as elastic_transport 8.19 does."""
import pathlib
import sys
import types

import pytest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "lib"))
import sync_awards

REFRESHED = {"_shards": {"total": 2, "successful": 2, "failed": 0}}


class ConnectionTimeout(Exception):
    pass


class FakeClient:
    """`answers` per request: an exception is raised, anything else returned; the last one repeats. A timeout is asked again
    only with retry_on_timeout, as in elastic_transport."""
    def __init__(self, answers, requests=None, **settings):
        self.answers, self.requests = answers, [] if requests is None else requests
        self.settings = {"request_timeout": 180, "max_retries": 3, "retry_on_timeout": False, **settings}
        self.indices = types.SimpleNamespace(refresh=self._refresh)

    def options(self, **kw):
        return FakeClient(self.answers, self.requests, **{**self.settings, **kw})

    def _refresh(self, index):
        for attempt in range(self.settings["max_retries"] + 1):
            self.requests.append((index, self.settings["request_timeout"]))
            answer = self.answers.pop(0) if len(self.answers) > 1 else self.answers[0]
            if not isinstance(answer, Exception):
                return answer
            if not self.settings["retry_on_timeout"] or attempt >= self.settings["max_retries"]:
                raise answer


def search(*answers):
    s = object.__new__(sync_awards.Search)                    # without __init__'s secret and mapping reads
    s.awards, s.redirects, s.client = "awards-v4", "merge-awards", FakeClient(list(answers))
    s.c = types.SimpleNamespace(versions={})
    return s


def test_a_refresh_that_times_out_once_is_asked_again():
    s = search(ConnectionTimeout(), REFRESHED)
    s.refresh("awards")
    assert s.client.requests == [("awards-v4", 300), ("awards-v4", 300)]
    s.refresh("redirects")
    assert s.client.requests[-1] == ("merge-awards", 300)
    assert {k: len(v) for k, v in s.c.versions["search_refresh_seconds"].items()} == {"awards": 1, "redirects": 1}


def test_a_refresh_that_always_times_out_stops_the_run():
    s = search(ConnectionTimeout())
    with pytest.raises(ConnectionTimeout):
        s.refresh("awards")
    assert len(s.client.requests) == 4


def test_a_refresh_with_a_failed_shard_still_stops_the_run():
    with pytest.raises(RuntimeError, match="REFRESH_FAILED_OR_INCOMPLETE"):
        search(ConnectionTimeout(), {"_shards": {"failed": 1}}).refresh("awards")


def test_three_attempts_that_fail_at_the_refresh_fit_the_job_limit():
    # an attempt reaches its first refresh after about 90 minutes (12 Dec 2026); jobs/nightly_grants.yaml stops the job at 21,600 s
    assert 3 * (90 * 60 + 4 * sync_awards.REFRESH_TIMEOUT_S) < 21_600
