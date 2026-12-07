"""Priompt Python adapter. Works with LangChain, LangGraph, or raw Python."""

from collections import OrderedDict
import logging
import os
import re
import threading
import time
from urllib.parse import unquote, urlparse, urlunparse

import grpc

from priompt_sdk.v1 import prompt_pb2, prompt_pb2_grpc


_TOKEN_SAFE = frozenset(
    b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-"
)
_SLOT_RE = re.compile(r"\{\{|\}\}|\{([A-Za-z0-9_]+)\}")


def _derive_slots(template):
    """Extract {slot} names in first-seen order, skipping escaped {{ / }}."""
    return list(
        dict.fromkeys(
            m.group(1) for m in _SLOT_RE.finditer(template) if m.group(1) is not None
        )
    )


def _subject(uri):
    """Map a prompt URI to the server's NATS subject (pubsub.Subject): one
    token per URI segment, every byte outside [A-Za-z0-9_-] percent-encoded
    with uppercase hex, so "priompt://acme.corp/x/a.b" ->
    "priompt.acme%2Ecorp.x.a%2Eb". Dot-free URIs map as before."""
    segs = uri.removeprefix("priompt://").split("/")
    return "priompt." + ".".join(
        "".join(chr(c) if c in _TOKEN_SAFE else f"%{c:02X}" for c in s.encode())
        for s in segs
    )


def _parse_url(raw):
    """Split a priompt://<token>@host:port connection URL into (host, token).
    A value without a scheme is treated as a bare host. Either part may be empty.
    """
    if "://" not in raw:
        return raw, None
    u = urlparse(raw)
    host = u.hostname or ""
    if u.port:
        host = f"{host}:{u.port}"
    return host, u.username


def _parse_nats_url(raw):
    """Strip userinfo from a NATS URL and return (clean_url, url_token).

    A NATS token embedded in URL userinfo (nats://<token>@host:port) is
    extracted and removed so it is passed via token= rather than left in the
    URL or echoed in error messages.
    """
    u = urlparse(raw)
    url_token = unquote(u.username) if u.username else None
    if u.hostname is None:
        return raw, url_token
    host = f"[{u.hostname}]" if ":" in u.hostname else u.hostname
    netloc = f"{host}:{u.port}" if u.port is not None else host
    clean = urlunparse((u.scheme, netloc, u.path, u.params, u.query, u.fragment))
    return clean, url_token


class PromptClient:
    def __init__(
        self,
        host=None,
        token=None,
        tls=False,
        ca_cert=None,
        client_cert=None,
        client_key=None,
        cache_ttl=0,
        cache_max_entries=1024,
        nats_url=None,
        url=None,
        nats_token=None,
    ):
        # One connection string covers local/self-host/cloud: pass url= or set
        # PRIOMPT_URL (priompt://<token>@host:port). An explicit host= wins.
        # Token precedence: token=, then PRIOMPT_TOKEN, then the URL's token
        # (the same order as the priompt CLI).
        if token is None:
            token = os.environ.get("PRIOMPT_TOKEN") or None
        if host is None:
            raw = url or os.environ.get("PRIOMPT_URL")
            if raw:
                host, url_token = _parse_url(raw)
                if token is None:
                    token = url_token
        if not host:
            raise ValueError("PromptClient needs host=, url=, or PRIOMPT_URL")
        if tls:
            # ca_cert, client_cert and client_key are all *paths*.
            #
            # client_cert/client_key are what let an agent reach a server started
            # with -client-ca, which refuses connections without a certificate
            # signed by that CA — before authentication runs at all. Without them
            # this client simply could not talk to an mTLS deployment, which made
            # mTLS a CLI-only feature even though agents are the consumers it
            # exists to protect.
            if bool(client_cert) != bool(client_key):
                raise ValueError("client_cert and client_key must be given together")
            creds = grpc.ssl_channel_credentials(
                root_certificates=open(ca_cert, "rb").read() if ca_cert else None,
                private_key=open(client_key, "rb").read() if client_key else None,
                certificate_chain=open(client_cert, "rb").read() if client_cert else None,
            )
            self._chan = grpc.secure_channel(host, creds)
        else:
            self._chan = grpc.insecure_channel(host)
        self._stub = prompt_pb2_grpc.PromptServiceStub(self._chan)
        self._token = token
        self._md = [("authorization", f"Bearer {token}")] if token else None
        # L1 (local) cache: key -> (value, expiry). cache_ttl=0 disables it.
        # Keys: a bare uri for get(); ("list", prefix) for list() so the two never
        # collide. The server only returns validated prompts, so anything cached is
        # valid; TTL is the staleness bound (a change shows up within cache_ttl s).
        if cache_max_entries is not None and cache_max_entries <= 0:
            raise ValueError("cache_max_entries must be positive or None")
        self._cache_ttl = cache_ttl
        self._cache_max_entries = cache_max_entries
        self._cache = OrderedDict()
        self._cache_lock = threading.Lock()
        self._cache_gen = 0
        self._nats_url = nats_url or os.environ.get("PRIOMPT_NATS_URL") or None
        self._nats_token = nats_token or None

    def _cache_get(self, key):
        """Return (found, value, gen). Deletes expired entries on lookup."""
        with self._cache_lock:
            hit = self._cache.get(key)
            if hit is not None:
                if hit[1] > time.monotonic():
                    self._cache.move_to_end(key)
                    return True, hit[0], self._cache_gen
                self._cache.pop(key, None)
            return False, None, self._cache_gen

    def _cache_set(self, key, value, gen):
        """Insert a cached entry if no invalidation raced, pruning expired and LRU entries."""
        now = time.monotonic()
        with self._cache_lock:
            # Skip caching if an invalidation raced with this in-flight read.
            if self._cache_gen != gen:
                return
            # Evict expired entries at the oldest end of the LRU order.
            while self._cache:
                oldest_key, (_, oldest_expiry) = next(iter(self._cache.items()))
                if oldest_expiry > now:
                    break
                self._cache.pop(oldest_key, None)
            self._cache[key] = (value, now + self._cache_ttl)
            self._cache.move_to_end(key)
            if self._cache_max_entries is not None and len(self._cache) > self._cache_max_entries:
                # Drop any remaining expired entries before evicting live LRU entries.
                expired = [k for k, (_, exp) in self._cache.items() if exp <= now]
                for k in expired:
                    self._cache.pop(k, None)
                while len(self._cache) > self._cache_max_entries:
                    self._cache.popitem(last=False)

    def get(self, uri, ref=""):
        """Fetch a prompt by priompt:// URI. Returns the GetPromptResponse.

        Pass `ref` (a branch name or commit hash) to pin a specific version
        instead of the served HEAD; pinned reads are not cached.
        """
        if ref:
            return self._stub.GetPrompt(
                prompt_pb2.GetPromptRequest(uri=uri, ref=ref), metadata=self._md
            )
        gen = 0
        if self._cache_ttl:
            found, cached, gen = self._cache_get(uri)
            if found:
                return cached
        resp = self._stub.GetPrompt(
            prompt_pb2.GetPromptRequest(uri=uri), metadata=self._md
        )
        if self._cache_ttl:
            self._cache_set(uri, resp, gen)
        return resp

    def list(self, prefix=""):
        """Browse a repo (a URI prefix) like a filesystem. Returns the entries
        (each with `uri` and `version_hash`) of every prompt whose URI starts with
        `prefix`, sorted. Empty prefix lists everything you're scoped to. Derive a
        tree by splitting each uri on "/".

        Cached client-side for cache_ttl seconds (like get); within that window a
        newly published prompt under `prefix` won't appear yet.
        """
        key = ("list", prefix)
        gen = 0
        if self._cache_ttl:
            found, cached, gen = self._cache_get(key)
            if found:
                return cached
        entries = self._stub.ListPrompts(
            prompt_pb2.ListPromptsRequest(prefix=prefix), metadata=self._md
        ).entries
        if self._cache_ttl:
            self._cache_set(key, entries, gen)
        return entries

    def diff(self, uri, new_template):
        """Semantic Propagation Diff of the stored prompt at `uri` vs an edited
        template, computed server-side with the server's embedding model.
        Returns the DiffPromptResponse (a list of Change with the three signals).
        """
        return self._stub.DiffPrompt(
            prompt_pb2.DiffPromptRequest(uri=uri, new_template=new_template),
            metadata=self._md,
        )

    def publish(self, uri, template, slots=None, message="", branch=""):
        """Validate and store a new prompt version on the server. Returns the
        PublishPromptResponse (with `version_hash`).

        When `slots` is None, placeholder names are derived from `template` in
        first-seen order (skipping escaped `{{` / `}}`). Pass `branch` to write
        to a non-default branch instead of `"main"`.
        """
        if slots is None:
            slots = _derive_slots(template)
        resp = self._stub.PublishPrompt(
            prompt_pb2.PublishPromptRequest(
                uri=uri,
                template=template,
                slots=slots,
                message=message,
                branch=branch,
            ),
            metadata=self._md,
        )
        # Unpinned get() and list() only serve the "main" HEAD, so non-main
        # branch publishes leave the local cache intact.
        if self._cache_ttl and branch in ("", "main"):
            with self._cache_lock:
                self._cache_gen += 1
                self._cache.pop(uri, None)
                for key in [
                    k
                    for k in self._cache
                    if isinstance(k, tuple) and k[0] == "list" and uri.startswith(k[1])
                ]:
                    self._cache.pop(key, None)
        return resp

    def subscribe(self, uri, on_change, reload=None):
        """Register as a subscriber: call on_change(version_hash, classification)
        whenever the prompt at `uri` is republished (push). `classification` is
        the semantic diff verdict (structural | localized tweak | minor edit |
        new | ""), so an agent can auto-reload a tweak but hold a structural
        change. TTL polling via cache_ttl is the pull side. Returns the daemon
        thread running the NATS subscription.

        `reload` is the reload policy for the client cache: a set of verdicts,
        e.g. {"minor edit", "localized tweak", "new"}, or a function
        (version_hash, classification) -> bool. A change it accepts is fetched
        into the cache before on_change runs, so get() returns it at once. Any
        other change is held: get() keeps returning the cached version until
        cache_ttl expires. The default (None) holds every change.

        Requires `pip install nats-py` and nats_url (or PRIOMPT_NATS_URL) set
        on the client. The broker token resolves in order: nats_token=, then
        userinfo in nats_url, then the client's API token. Raises
        ConnectionError if the broker can't be reached or refuses the
        connection, e.g. a wrong NATS token ('Authorization Violation').
        """
        if not self._nats_url:
            raise ValueError("set nats_url or PRIOMPT_NATS_URL on PromptClient to subscribe")

        import asyncio
        import json

        import nats

        clean_url, url_token = _parse_nats_url(self._nats_url)
        nats_token = self._nats_token or url_token or self._token

        subject = _subject(uri)
        ready = threading.Event()
        failed = []  # the initial connect error, if any
        log = logging.getLogger("priompt_sdk")

        async def on_error(e):
            # Before the first connect succeeds, raising here aborts nats.connect
            # (it awaits this callback), so a wrong token fails subscribe() at
            # once instead of retrying for minutes. Afterwards, nats-py
            # reconnects by itself; log one line, not a traceback.
            if not ready.is_set():
                raise e
            log.warning("priompt subscribe %s: %s", uri, e)

        def run():
            async def main():
                try:
                    nc = await nats.connect(
                        clean_url, error_cb=on_error, token=nats_token
                    )
                except Exception as e:
                    failed.append(e)
                    ready.set()
                    return

                async def handler(msg):
                    try:
                        ev = json.loads(msg.data.decode())
                        version = ev.get("version", "")
                        classification = ev.get("classification", "")
                    except (ValueError, AttributeError):
                        version, classification = msg.data.decode(), ""  # pre-0.7 bare-hash body
                    if callable(reload):
                        accept = reload(version, classification)
                    else:
                        accept = classification in (reload or ())
                    # Only an accepted change refreshes the cache; a held one
                    # keeps serving the cached version until cache_ttl expires.
                    if accept and self._cache_ttl:
                        with self._cache_lock:
                            self._cache_gen += 1
                            self._cache.pop(uri, None)  # drop stale cache
                        self.get(uri)  # refetch now so the next get() is warm
                    on_change(version, classification)

                await nc.subscribe(subject, cb=handler)
                ready.set()
                while True:
                    await asyncio.sleep(3600)

            asyncio.run(main())

        t = threading.Thread(target=run, daemon=True)
        t.start()
        ready.wait()
        if failed:
            e = failed[0]
            u = urlparse(clean_url)  # don't echo the token
            detail = str(e) or type(e).__name__
            for secret in (nats_token, url_token):
                if secret:
                    detail = detail.replace(secret, "[redacted]")
            raise ConnectionError(
                f"subscribe: cannot connect to NATS at {u.hostname}:{u.port or 4222}: "
                f"{detail}"
            ) from e
        return t

    def close(self):
        self._chan.close()
