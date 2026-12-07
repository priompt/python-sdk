"""Tests for the Priompt Python client's cache logic and URI mapping.

The gRPC stub is faked (no server, no network) so we can assert exactly how
many RPCs the cache lets through. Time is driven by a fake clock so TTL tests
are deterministic. Most cases here are "looks like it worked but returned the
wrong thing" traps: a pinned read served from the HEAD cache, a get()/list()
key collision, a value handed back after its TTL expired.
"""

import threading

import pytest

from priompt_sdk import PromptClient
from priompt_sdk.client import _derive_slots, _subject


class FakeStub:
    """Records call counts and returns a distinct token per RPC so a caller can
    tell a fresh response from a cached one."""

    def __init__(self):
        self.get_calls = 0
        self.list_calls = 0
        self.diff_calls = 0
        self.publish_calls = 0
        self.last_publish = None

    def GetPrompt(self, req, metadata=None):
        self.get_calls += 1
        # echo back what was asked + a sequence number to prove freshness
        return f"get:{req.uri}:{req.ref}:{self.get_calls}"

    def ListPrompts(self, req, metadata=None):
        self.list_calls += 1
        return type("Resp", (), {"entries": f"list:{req.prefix}:{self.list_calls}"})

    def DiffPrompt(self, req, metadata=None):
        self.diff_calls += 1
        return f"diff:{req.uri}:{self.diff_calls}"

    def PublishPrompt(self, req, metadata=None):
        self.publish_calls += 1
        self.last_publish = (req, metadata)
        return type("Resp", (), {"version_hash": f"pub:{req.uri}:{self.publish_calls}"})


@pytest.fixture
def clock(monkeypatch):
    """A settable monotonic clock. clock.now advances only when we say so."""
    import priompt_sdk.client as mod

    state = {"t": 1000.0}
    monkeypatch.setattr(mod.time, "monotonic", lambda: state["t"])

    class Clock:
        def advance(self, dt):
            state["t"] += dt

    return Clock()


def make_client(cache_ttl=0):
    # insecure_channel is lazy (no connect until an RPC), so no server needed;
    # we swap in the fake stub before any call.
    c = PromptClient("localhost:1", cache_ttl=cache_ttl)
    c._stub = FakeStub()
    return c


# --- _subject: pure URI -> NATS subject mapping ---------------------------

@pytest.mark.parametrize("uri,expected", [
    ("priompt://team/agent/sys", "priompt.team.agent.sys"),
    ("priompt://a", "priompt.a"),
    ("team/agent", "priompt.team.agent"),          # no scheme prefix
    ("priompt://a/b/", "priompt.a.b."),           # trailing slash preserved
    # Server's encoding (priompt pubsub.Subject): bytes outside [A-Za-z0-9_-]
    # are percent-encoded per segment, uppercase hex.
    ("priompt://acme/support/agent-v2_x", "priompt.acme.support.agent-v2_x"),
    ("priompt://acme.corp/x/a.b", "priompt.acme%2Ecorp.x.a%2Eb"),
    ("priompt://a/*/>", "priompt.a.%2A.%3E"),       # no wildcards
    ("priompt://a/café", "priompt.a.caf%C3%A9"),  # UTF-8 bytes
])
def test_subject(uri, expected):
    assert _subject(uri) == expected


@pytest.mark.parametrize("a,b", [
    # The server's collision cases (TestSubjectIsInjective): distinct URIs
    # must get distinct subjects even when a segment contains a dot.
    ("priompt://acme/a.b", "priompt://acme/a/b"),
    ("priompt://acme/corp/x", "priompt://acme.corp/x"),
    ("priompt://acme/a.b/c", "priompt://acme/a/b.c"),
])
def test_subject_is_injective(a, b):
    assert _subject(a) != _subject(b)


# --- caching happy path ---------------------------------------------------

def test_get_caches_within_ttl(clock):
    c = make_client(cache_ttl=10)
    first = c.get("priompt://x")
    second = c.get("priompt://x")
    assert first == second
    assert c._stub.get_calls == 1  # second served from cache


def test_ttl_zero_disables_cache():
    c = make_client(cache_ttl=0)
    c.get("priompt://x")
    c.get("priompt://x")
    assert c._stub.get_calls == 2  # no caching at all


# --- expected-failure traps ----------------------------------------------

def test_expired_entry_is_refetched_not_served(clock):
    """Perceived success: a value is in the cache. Trap: it's past its TTL, so
    serving it would be a stale read. Must refetch."""
    c = make_client(cache_ttl=10)
    a = c.get("priompt://x")
    clock.advance(11)  # cross the TTL boundary
    b = c.get("priompt://x")
    assert c._stub.get_calls == 2
    assert a != b  # got a genuinely fresh response, not the stale one


def test_pinned_read_is_never_cached(clock):
    """A ref= read pins a specific version and must not be cached, or a later
    pinned read would silently get an old pin."""
    c = make_client(cache_ttl=10)
    c.get("priompt://x", ref="abc123")
    c.get("priompt://x", ref="abc123")
    assert c._stub.get_calls == 2  # each pinned read hits the server


def test_pinned_read_does_not_poison_head_cache(clock):
    """The dangerous version of the above: a pinned read must not populate (or
    be served from) the HEAD cache. Otherwise get(uri) returns the pinned
    version instead of HEAD."""
    c = make_client(cache_ttl=10)
    pinned = c.get("priompt://x", ref="abc123")
    head = c.get("priompt://x")  # HEAD read, no ref
    assert pinned != head
    assert c._stub.get_calls == 2  # HEAD was not served from the pinned read


def test_get_and_list_keys_do_not_collide(clock):
    """get() keys the cache by bare uri; list() by ("list", prefix). If they
    collided, list('priompt://x') would return a cached GetPrompt response."""
    c = make_client(cache_ttl=10)
    g = c.get("priompt://x")
    lst = c.list("priompt://x")  # same string as the get key
    assert g != lst
    assert c._stub.get_calls == 1 and c._stub.list_calls == 1


def test_list_caches_within_ttl(clock):
    c = make_client(cache_ttl=10)
    a = c.list("team/")
    b = c.list("team/")
    assert a == b
    assert c._stub.list_calls == 1


def test_diff_is_never_cached():
    c = make_client(cache_ttl=10)
    c.diff("priompt://x", "new template")
    c.diff("priompt://x", "new template")
    assert c._stub.diff_calls == 2


def test_subscribe_requires_nats_url(monkeypatch):
    monkeypatch.delenv("PRIOMPT_NATS_URL", raising=False)
    c = make_client()
    with pytest.raises(ValueError):
        c.subscribe("priompt://x", lambda *_: None)


# --- subscribe: PRIOMPT_NATS_URL and nats_token precedence ---------------


def _install_recording_nats(monkeypatch):
    import sys
    import types

    calls = []

    class FakeNC:
        async def subscribe(self, subject, cb):
            return None

    async def connect(url, **kw):
        calls.append((url, kw))
        return FakeNC()

    monkeypatch.setitem(sys.modules, "nats", types.SimpleNamespace(connect=connect))
    return calls


def test_subscribe_reads_priompt_nats_url_and_defaults_to_api_token(monkeypatch):
    monkeypatch.setenv("PRIOMPT_URL", "priompt://apifromurl@localhost:8443")
    monkeypatch.setenv("PRIOMPT_NATS_URL", "nats://127.0.0.1:4222")
    monkeypatch.delenv("PRIOMPT_TOKEN", raising=False)
    calls = _install_recording_nats(monkeypatch)

    c = PromptClient()
    c.subscribe("priompt://acme/x", lambda *_: None)

    assert len(calls) == 1
    url, kw = calls[0]
    assert url == "nats://127.0.0.1:4222"
    assert kw["token"] == "apifromurl"


def test_subscribe_nats_token_precedence_and_url_stripping(monkeypatch):
    monkeypatch.delenv("PRIOMPT_URL", raising=False)
    monkeypatch.delenv("PRIOMPT_TOKEN", raising=False)
    monkeypatch.delenv("PRIOMPT_NATS_URL", raising=False)
    calls = _install_recording_nats(monkeypatch)

    # 1. Explicit nats_token= beats URL userinfo and API token; userinfo is stripped.
    c1 = PromptClient(
        host="localhost:8443",
        token="apitok",
        nats_url="nats://urltok@127.0.0.1:4222",
        nats_token="explicit-nats",
    )
    c1.subscribe("priompt://acme/x", lambda *_: None)

    # 2. Without nats_token=, URL userinfo beats API token; userinfo is stripped.
    c2 = PromptClient(
        host="localhost:8443",
        token="apitok",
        nats_url="nats://urltok@127.0.0.1:4222",
    )
    c2.subscribe("priompt://acme/x", lambda *_: None)

    # 3. Without nats_token= or URL userinfo, falls back to the client's API token.
    c3 = PromptClient(
        host="localhost:8443",
        token="apitok",
        nats_url="nats://127.0.0.1:4222",
    )
    c3.subscribe("priompt://acme/x", lambda *_: None)

    # 4. With no credentials anywhere, token=None is passed.
    c4 = PromptClient(
        host="localhost:8443",
        nats_url="nats://127.0.0.1:4222",
    )
    c4.subscribe("priompt://acme/x", lambda *_: None)

    assert [(u, kw["token"]) for u, kw in calls] == [
        ("nats://127.0.0.1:4222", "explicit-nats"),
        ("nats://127.0.0.1:4222", "urltok"),
        ("nats://127.0.0.1:4222", "apitok"),
        ("nats://127.0.0.1:4222", None),
    ]


def test_subscribe_explicit_nats_url_beats_env(monkeypatch):
    monkeypatch.setenv("PRIOMPT_NATS_URL", "nats://env-broker:4222")
    monkeypatch.delenv("PRIOMPT_TOKEN", raising=False)
    calls = _install_recording_nats(monkeypatch)

    c = PromptClient(host="localhost:8443", nats_url="nats://arg-broker:5222")
    c.subscribe("priompt://acme/x", lambda *_: None)

    assert calls[0][0] == "nats://arg-broker:5222"
    assert calls[0][1]["token"] is None


def test_subscribe_error_redacts_nats_token(monkeypatch):
    import sys
    import types

    async def failing_connect(url, error_cb=None, **kw):
        err = Exception(f"rejected token={kw.get('token')}")
        if error_cb:
            await error_cb(err)
        raise err

    monkeypatch.setitem(sys.modules, "nats", types.SimpleNamespace(connect=failing_connect))
    c = PromptClient(
        "localhost:1",
        nats_url="nats://127.0.0.1:4222",
        nats_token="super-secret-nats-token",
    )
    with pytest.raises(ConnectionError) as exc:
        c.subscribe("priompt://x", lambda *_: None)
    assert "super-secret-nats-token" not in str(exc.value)
    assert "127.0.0.1:4222" in str(exc.value)


# --- subscribe: the reload policy controls the cache ----------------------

@pytest.fixture
def fake_nats(monkeypatch):
    """Swap in a fake `nats` module that captures the subscription callback, so
    a test can deliver an event without a broker. deliver(body) runs the
    handler to completion on the calling thread."""
    import asyncio
    import json
    import sys
    import types

    subscribed = threading.Event()
    state = {}

    class FakeNC:
        async def subscribe(self, subject, cb):
            state["cb"] = cb
            subscribed.set()

    async def connect(url, **kw):
        return FakeNC()

    monkeypatch.setitem(sys.modules, "nats", types.SimpleNamespace(connect=connect))

    def deliver(version, classification):
        assert subscribed.wait(5), "subscribe() never registered a handler"
        body = json.dumps({"version": version, "classification": classification})
        asyncio.run(state["cb"](types.SimpleNamespace(data=body.encode())))

    return deliver


def make_subscriber(cache_ttl=30):
    c = PromptClient("localhost:1", cache_ttl=cache_ttl, nats_url="nats://fake:4222")
    c._stub = FakeStub()
    return c


def test_held_change_keeps_cached_version(clock, fake_nats):
    """#3: a change the policy holds must not refresh the cache, or get()
    serves the held version anyway."""
    c = make_subscriber()
    before = c.get("priompt://x")
    seen = []
    c.subscribe("priompt://x", lambda v, cls: seen.append((v, cls)),
                reload={"minor edit", "localized tweak", "new"})
    fake_nats("v2", "structural")
    assert seen == [("v2", "structural")]
    assert c.get("priompt://x") == before
    assert c._stub.get_calls == 1


def test_default_policy_holds_every_change(clock, fake_nats):
    c = make_subscriber()
    before = c.get("priompt://x")
    c.subscribe("priompt://x", lambda *_: None)
    fake_nats("v2", "minor edit")
    assert c.get("priompt://x") == before


def test_accepted_change_refreshes_cache_before_on_change(clock, fake_nats):
    """A change the policy accepts is in the cache by the time on_change runs,
    so get() inside the callback already returns it."""
    c = make_subscriber()
    before = c.get("priompt://x")
    inside = []
    c.subscribe("priompt://x", lambda v, cls: inside.append(c.get("priompt://x")),
                reload={"localized tweak"})
    fake_nats("v2", "localized tweak")
    assert inside and inside[0] != before
    assert c.get("priompt://x") == inside[0]
    assert c._stub.get_calls == 2


def test_reload_policy_can_be_a_function(clock, fake_nats):
    c = make_subscriber()
    before = c.get("priompt://x")
    c.subscribe("priompt://x", lambda *_: None,
                reload=lambda version, cls: cls != "structural")
    fake_nats("v2", "structural")
    assert c.get("priompt://x") == before
    fake_nats("v3", "")
    assert c.get("priompt://x") != before


# --- stress: lock-free cache under concurrent readers ---------------------

def test_concurrent_gets_do_not_crash_or_corrupt(clock):
    """The cache is a plain dict with no lock (ponytail: fine for CPython, RPC
    dedup under a race is best-effort). Hammer it from many threads on many
    keys and assert every reader got a correct, self-consistent value and the
    dict didn't corrupt."""
    c = make_client(cache_ttl=100)
    keys = [f"priompt://k{i}" for i in range(20)]
    errors = []

    def worker():
        try:
            for _ in range(200):
                for k in keys:
                    v = c.get(k)
                    # value must belong to the key we asked for
                    assert v.startswith(f"get:{k}:")
        except Exception as e:  # noqa: BLE401 - collect for the assert below
            errors.append(e)

    threads = [threading.Thread(target=worker) for _ in range(16)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert not errors, errors
    assert len(c._cache) == len(keys)  # one entry per key, no garbage


def test_subscribe_raises_when_broker_refuses(monkeypatch):
    """#4: with a wrong NATS token the broker answers 'Authorization
    Violation'. subscribe() must raise that to the caller, not log tracebacks
    from a background thread and return as if it were subscribed."""
    import sys
    import types

    class AuthError(Exception):
        pass

    async def connect(url, error_cb=None, **kw):
        # Like nats-py: report each failed attempt to error_cb, then give up.
        err = AuthError("nats: 'Authorization Violation'")
        for _ in range(3):
            if error_cb:
                await error_cb(err)
        raise err

    monkeypatch.setitem(sys.modules, "nats", types.SimpleNamespace(connect=connect))
    c = PromptClient("localhost:1", nats_url="nats://WRONG@127.0.0.1:4222")
    with pytest.raises(ConnectionError, match="Authorization Violation") as exc:
        c.subscribe("priompt://x", lambda *_: None)
    assert "WRONG" not in str(exc.value)  # the token is not echoed


# --- token resolution: token=, then PRIOMPT_TOKEN, then the URL's token ---

def _bearer(c):
    return dict(c._md or [])["authorization"] if c._md else None


def test_reads_priompt_token_env(monkeypatch):
    """#5: the client must read PRIOMPT_TOKEN like the CLI does."""
    monkeypatch.delenv("PRIOMPT_URL", raising=False)
    monkeypatch.setenv("PRIOMPT_TOKEN", "envtok")
    assert _bearer(PromptClient("localhost:1")) == "Bearer envtok"


def test_token_precedence(monkeypatch):
    monkeypatch.setenv("PRIOMPT_TOKEN", "envtok")
    # PRIOMPT_TOKEN beats the token inside the URL...
    assert _bearer(PromptClient(url="priompt://urltok@localhost:1")) == "Bearer envtok"
    # ...and an explicit token= beats both.
    c = PromptClient(url="priompt://urltok@localhost:1", token="argtok")
    assert _bearer(c) == "Bearer argtok"
    # Without PRIOMPT_TOKEN, the URL's token is used.
    monkeypatch.delenv("PRIOMPT_TOKEN")
    assert _bearer(PromptClient(url="priompt://urltok@localhost:1")) == "Bearer urltok"
    assert _bearer(PromptClient("localhost:1")) is None


def test_subscribe_nats_default_port(monkeypatch):
    """NATS connection errors show port 4222 when URL has no port, and explicit port otherwise."""
    import sys
    import types

    async def connect_no_port(url, error_cb=None, **kw):
        err = Exception("TimeoutError")
        if error_cb:
            await error_cb(err)
        raise err

    monkeypatch.setitem(sys.modules, "nats", types.SimpleNamespace(connect=connect_no_port))
    
    # Case 1: No port in URL -> should default to 4222
    c1 = PromptClient("localhost:1", nats_url="nats://secret-token@127.0.0.1")
    with pytest.raises(ConnectionError) as exc1:
        c1.subscribe("priompt://x", lambda *_: None)
    assert "127.0.0.1:4222" in str(exc1.value)
    assert "secret-token" not in str(exc1.value)

    # Case 2: Explicit port in URL -> should preserve explicit port
    c2 = PromptClient("localhost:1", nats_url="nats://secret-token@127.0.0.1:5222")
    with pytest.raises(ConnectionError) as exc2:
        c2.subscribe("priompt://x", lambda *_: None)
    assert "127.0.0.1:5222" in str(exc2.value)
    assert "secret-token" not in str(exc2.value)


# --- publish: slot derivation and cache invalidation ----------------------

@pytest.mark.parametrize("template,expected", [
    ("Hi {name}, welcome to {org}!", ["name", "org"]),
    ("{b} then {a} then {b} and {c} and {a}", ["b", "a", "c"]),
    ("No placeholders here.", []),
    ("Literal {{name}} and {{org}} braces.", []),
    ("{{{name}}} {org} {{\"k\": \"{val}\"}}", ["name", "org", "val"]),
    ("{user_id_1} and {Item2}", ["user_id_1", "Item2"]),
])
def test_derive_slots(template, expected):
    assert _derive_slots(template) == expected


def test_publish_derives_slots_and_forwards_fields():
    c = PromptClient("localhost:1", token="tok123")
    c._stub = FakeStub()
    resp = c.publish(
        "priompt://acme/onboarding/welcome",
        "Hi {name}, welcome to {org}! Bye {name}.",
        message="friendlier greeting",
        branch="draft",
    )
    assert resp.version_hash == "pub:priompt://acme/onboarding/welcome:1"
    req, md = c._stub.last_publish
    assert req.uri == "priompt://acme/onboarding/welcome"
    assert req.template == "Hi {name}, welcome to {org}! Bye {name}."
    assert list(req.slots) == ["name", "org"]
    assert req.message == "friendlier greeting"
    assert req.branch == "draft"
    assert md == [("authorization", "Bearer tok123")]


def test_publish_respects_explicit_slots():
    c = make_client()
    c.publish("priompt://x", "Hi {name}!", slots=["custom"])
    req, _ = c._stub.last_publish
    assert list(req.slots) == ["custom"]

    # An explicit empty list must not fall back to derivation.
    c.publish("priompt://x", "Hi {name}!", slots=[])
    req, _ = c._stub.last_publish
    assert list(req.slots) == []


def test_publish_invalidates_get_and_matching_list_cache(clock):
    c = make_client(cache_ttl=10)
    uri = "priompt://acme/onboarding/welcome"
    other = "priompt://acme/onboarding/goodbye"

    before_get = c.get(uri)
    before_other = c.get(other)
    before_all = c.list("")
    before_acme = c.list("priompt://acme/")
    before_unrelated = c.list("priompt://other/")

    c.publish(uri, "Hi {name}!")

    # Published URI and matching list prefixes are evicted and refetched.
    assert c.get(uri) != before_get
    assert c.list("") != before_all
    assert c.list("priompt://acme/") != before_acme
    # Unrelated get() and list() entries remain warm in the cache.
    assert c.get(other) == before_other
    assert c.list("priompt://other/") == before_unrelated
    assert c._stub.get_calls == 3
    assert c._stub.list_calls == 5


def test_publish_to_main_invalidates_cache(clock):
    c = make_client(cache_ttl=10)
    uri = "priompt://acme/onboarding/welcome"
    before_get = c.get(uri)
    before_list = c.list("priompt://acme/")

    c.publish(uri, "Hi {name}!", branch="main")

    assert c.get(uri) != before_get
    assert c.list("priompt://acme/") != before_list


def test_publish_to_non_main_branch_keeps_cache(clock):
    c = make_client(cache_ttl=10)
    uri = "priompt://acme/onboarding/welcome"
    before_get = c.get(uri)
    before_list = c.list("priompt://acme/")

    c.publish(uri, "Hi {name}!", branch="experiment")

    assert c.get(uri) == before_get
    assert c.list("priompt://acme/") == before_list
    assert c._stub.get_calls == 1
    assert c._stub.list_calls == 1


def test_publish_prevents_in_flight_get_from_repopulating_stale_cache(clock):
    """An in-flight get() that started before publish() must not write its
    pre-publish response into the cache after publish() invalidates it."""
    read_started = threading.Event()
    allow_read_finish = threading.Event()

    class BlockingGetStub(FakeStub):
        def GetPrompt(self, req, metadata=None):
            resp = super().GetPrompt(req, metadata=metadata)
            if self.get_calls == 1:
                read_started.set()
                assert allow_read_finish.wait(5)
            return resp

    c = PromptClient("localhost:1", cache_ttl=10)
    c._stub = BlockingGetStub()
    uri = "priompt://acme/onboarding/welcome"
    stale_result = []

    t = threading.Thread(target=lambda: stale_result.append(c.get(uri)))
    t.start()
    assert read_started.wait(5)

    c.publish(uri, "Hi {name}!")
    allow_read_finish.set()
    t.join(5)
    assert not t.is_alive()
    assert stale_result == [f"get:{uri}::1"]

    # Next read must refetch from the server instead of serving stale data.
    fresh = c.get(uri)
    assert fresh == f"get:{uri}::2"
    assert c._stub.get_calls == 2
    # Subsequent reads populate and hit the cache normally.
    assert c.get(uri) == fresh
    assert c._stub.get_calls == 2


def test_publish_prevents_in_flight_list_from_repopulating_stale_cache(clock):
    """An in-flight list() that started before publish() must not write its
    pre-publish entries into the cache after publish() invalidates it."""
    read_started = threading.Event()
    allow_read_finish = threading.Event()

    class BlockingListStub(FakeStub):
        def ListPrompts(self, req, metadata=None):
            resp = super().ListPrompts(req, metadata=metadata)
            if self.list_calls == 1:
                read_started.set()
                assert allow_read_finish.wait(5)
            return resp

    c = PromptClient("localhost:1", cache_ttl=10)
    c._stub = BlockingListStub()
    prefix = "priompt://acme/"
    uri = "priompt://acme/onboarding/welcome"
    stale_result = []

    t = threading.Thread(target=lambda: stale_result.append(c.list(prefix)))
    t.start()
    assert read_started.wait(5)

    c.publish(uri, "Hi {name}!")
    allow_read_finish.set()
    t.join(5)
    assert not t.is_alive()
    assert stale_result == [f"list:{prefix}:1"]

    # Next list() must refetch instead of serving the pre-publish snapshot.
    fresh = c.list(prefix)
    assert fresh == f"list:{prefix}:2"
    assert c._stub.list_calls == 2
    # Subsequent list() calls hit the cache normally.
    assert c.list(prefix) == fresh
    assert c._stub.list_calls == 2


# --- cache eviction: expired cleanup and bounded LRU size -----------------


def test_expired_get_and_list_entries_are_evicted(clock):
    c = make_client(cache_ttl=1)
    for i in range(200):
        c.get(f"priompt://acme/p{i}")
        clock.advance(2)
    # Every previous entry expired; only the latest remains.
    assert len(c._cache) == 1

    # Expired list() entries are also evicted as new prefixes arrive.
    for i in range(50):
        c.list(f"priompt://acme/ns{i}/")
        clock.advance(2)
    assert len(c._cache) == 1


def test_expired_entry_deleted_on_lookup_even_if_rpc_fails(clock):
    class FailingOnSecondStub(FakeStub):
        def GetPrompt(self, req, metadata=None):
            if self.get_calls >= 1:
                raise RuntimeError("transient error")
            return super().GetPrompt(req, metadata=metadata)

    c = PromptClient("localhost:1", cache_ttl=5)
    c._stub = FailingOnSecondStub()
    c.get("priompt://acme/p1")
    assert "priompt://acme/p1" in c._cache

    clock.advance(10)
    with pytest.raises(RuntimeError, match="transient error"):
        c.get("priompt://acme/p1")
    # Lookup removed the stale entry before the RPC failed.
    assert "priompt://acme/p1" not in c._cache


def test_cache_max_entries_evicts_least_recently_used(clock):
    c = PromptClient("localhost:1", cache_ttl=60, cache_max_entries=3)
    c._stub = FakeStub()

    a = c.get("priompt://acme/a")
    b = c.get("priompt://acme/b")
    c_val = c.get("priompt://acme/c")
    assert len(c._cache) == 3

    # Touch "a" so "b" becomes least recently used.
    assert c.get("priompt://acme/a") == a
    d = c.get("priompt://acme/d")

    assert len(c._cache) == 3
    assert "priompt://acme/b" not in c._cache
    assert c.get("priompt://acme/a") == a
    assert c.get("priompt://acme/c") == c_val
    assert c.get("priompt://acme/d") == d
    assert c._stub.get_calls == 4

    # Re-reading evicted "b" hits the server again.
    assert c.get("priompt://acme/b") != b
    assert c._stub.get_calls == 5


def test_cache_max_entries_rejects_non_positive():
    with pytest.raises(ValueError, match="cache_max_entries"):
        PromptClient("localhost:1", cache_ttl=10, cache_max_entries=0)
    with pytest.raises(ValueError, match="cache_max_entries"):
        PromptClient("localhost:1", cache_ttl=10, cache_max_entries=-5)
