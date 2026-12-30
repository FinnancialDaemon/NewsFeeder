"""The newsfeeder daemon: `python -m newsfeeder [--instance NAME] [--home DIR] [--port N] [run]`.

Opens `news.db`, serves the read-only news API on 127.0.0.1 and runs the crawler in a thread. Every tick the crawler
re-reads the user's choices from `news.db` (enabled sources and intervals, domain allow-list, watchlist and company
names, SEC contact), so a CLI change takes effect without a restart. Nothing is crawled until the user enables a
source. The Finnhub key is read from `<home>/secrets/finnhub.key` (mode 600) by a callable and travels only in a
request header. A daily counts job (counts.py) runs in the same loop when the user set a schedule. SIGTERM/SIGINT stop the server and the crawler cleanly.
"""
import os
import signal
import subprocess
import threading

from newsfeeder import settings, sources as news_sources
from newsfeeder.api import NewsContext, make_server
from newsfeeder.clock import SystemClock
from newsfeeder import market as market_clock
from newsfeeder.crawler import Crawler
from newsfeeder.errors import ConfigError, NewsFeederError
from newsfeeder.fetch import resolve_contact
from newsfeeder.sink import Drainer
from newsfeeder import dbconfig, lookup
from newsfeeder.counts import CountsJob
from newsfeeder.eodhd_schedule import EodhdNewsJob

SEC_HOST, SEC_MIN_INTERVAL = news_sources.SEC_HOST, news_sources.SEC_MIN_INTERVAL
TICK_POLL_S = 1.0


def finnhub_key_reader(instance):
    """A callable giving the Finnhub key from the secrets directory ('' when absent); read on every use."""
    path = instance.secrets_dir / "finnhub.key"

    def read() -> str:
        try:
            return path.read_text().strip()
        except OSError:
            return ""
    return read


class StoreSettings:
    """The crawler's inputs, read from news.db on each call."""

    def __init__(self, store, key_reader, fetcher=None):
        self.store, self.key_reader = store, key_reader
        self._injected = fetcher
        self._http = None
        self._http_sig = None

    def sources(self) -> list[dict]:
        out = []
        for s in settings.stored_sources(self.store):
            if s.get("adapter") == "finnhub":
                s = dict(s, params=dict(s.get("params") or {}, api_key=self.key_reader))
            out.append(s)
        return out

    def watchlist(self) -> dict:
        return settings.watchlist_names(self.store)

    def fetcher(self):
        """Rebuilt only when the domain list or the contact changed; SEC requests are paced at 10 per second."""
        if self._injected is not None:
            return self._injected
        domains = tuple(settings.stored_domains(self.store))
        contact = resolve_contact(self.store.get_setting(settings.CONTACT_KEY, ""))[0]
        if (domains, contact) != self._http_sig:
            self._http = news_sources.build_fetcher(domains, contact)
            self._http_sig = (domains, contact)
        return self._http


class _SettingsFetcher:
    """What the Crawler calls: delegates to the current fetcher built from the latest settings."""

    def __init__(self, cfg):
        self.cfg = cfg

    def fetch(self, req, validators=None):
        return self.cfg.fetcher().fetch(req, validators)


def _crawl_thread(cfg, store, clock, stop, poll_s, out, lost=None, counts_job=None, eodhd_news_job=None):
    crawler = Crawler(store, _SettingsFetcher(cfg), clock, cfg.sources, cfg.watchlist, market=lambda: market_clock.load(store))
    _crawl_loop(crawler, counts_job, store, stop, poll_s, out, lost, eodhd_news_job)


def _crawl_loop(crawler, counts_job, store, stop, poll_s, out, lost=None, eodhd_news_job=None):
    """Crawl tick, then the daily counts job and scheduled EODHD news refresh (when configured and due). Each is isolated."""
    while not stop.is_set():
        try:
            store.check_writer_lock()        # Postgres: the single-writer lock must still be held, else stop
        except ConfigError as e:
            out(f"error: {e}")
            if lost is not None:
                lost.set()
            stop.set()
            return
        try:
            crawler.tick()
        except Exception as e:          # a bad tick must not end the daemon
            out(f"crawl tick failed: {type(e).__name__}: {e}")
        if counts_job is not None:
            try:
                counts_job.tick()
            except Exception as e:      # the job isolates itself; this is the last line of defence
                out(f"counts job failed: {type(e).__name__}")
        if eodhd_news_job is not None:
            try:
                eodhd_news_job.tick()
            except Exception as e:      # same isolation guarantee
                out(f"eodhd refresh failed: {type(e).__name__}")
        stop.wait(poll_s)


def run(instance, out=None, *, port=None, fetcher=None, sink_opener=None, stop=None, on_ready=None, clock=None, poll_s=TICK_POLL_S,
        handle_signals=True) -> int:
    """Run the daemon in the foreground until `stop` is set or SIGTERM/SIGINT. Returns the exit code.

    `port`, `fetcher`, `stop`, `on_ready(port)` and `clock` are for tests; a daemon start passes none of them."""
    from newsfeeder.auth import AuthStore
    out = out or (lambda text: print(text, flush=True))
    clock = clock or SystemClock()
    stop = stop or threading.Event()
    try:
        store = dbconfig.open_store(instance, clock, writer=True)     # Postgres: refuses when another crawler holds the lock
    except (NewsFeederError, OSError) as e:
        out(f"error: newsfeeder could not open its database: {e}")
        return 1
    try:
        auth_db = dbconfig.auth_target(instance, store)
        AuthStore(auth_db, clock).close()                     # SQLite: creates the token file (mode 600) when absent
        ctx = NewsContext(store=store, auth_db=auth_db, clock=clock)
        server = make_server(ctx, "127.0.0.1", instance.port if port is None else port)
    except (NewsFeederError, OSError) as e:
        store.close()
        out(f"error: newsfeeder could not start: {e}")
        return 1
    if handle_signals:
        signal.signal(signal.SIGTERM, lambda *_: stop.set())
        signal.signal(signal.SIGINT, lambda *_: stop.set())
    cfg = StoreSettings(store, finnhub_key_reader(instance), fetcher)
    lost = threading.Event()
    counts_job = CountsJob(store, clock, cfg.fetcher, lambda: lookup.read_token(instance), out)
    eodhd_news_job = EodhdNewsJob(store, clock, cfg.fetcher, lambda: lookup.read_token(instance), out)
    crawler = threading.Thread(target=_crawl_thread, args=(cfg, store, clock, stop, poll_s, out, lost, counts_job, eodhd_news_job), name="crawler", daemon=True)
    drain = threading.Thread(target=Drainer(store, opener=sink_opener).run, args=(stop, out), name="sink-drain", daemon=True)
    serving = threading.Thread(target=server.serve_forever, name="newsfeeder-api", daemon=True)
    bound = server.server_address[1]
    crawler.start()
    drain.start()            # idle while no event sink is set (the default)
    serving.start()
    out(f"newsfeeder up on 127.0.0.1:{bound} (instance {instance.name})")
    if on_ready:
        on_ready(bound)
    stop.wait()
    server.shutdown()
    server.server_close()
    crawler.join(timeout=30)
    drain.join(timeout=10)
    serving.join(timeout=5)
    store.close()
    out("newsfeeder stopped")
    return 1 if lost.is_set() else 0


def pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def read_pid(instance):
    """The pid in the pidfile when that process is alive, else None (a stale file is removed)."""
    try:
        pid = int(instance.pidfile.read_text().strip())
    except (OSError, ValueError):
        return None
    if pid_alive(pid):
        return pid
    instance.pidfile.unlink(missing_ok=True)
    return None


def run_with_pidfile(instance, out=None, **kwargs) -> int:
    """`run`, guarded by a pidfile: refuses when another daemon of this instance runs; removed on exit."""
    out = out or (lambda text: print(text, flush=True))
    instance.run_dir.mkdir(parents=True, exist_ok=True)
    for _ in range(3):
        existing = read_pid(instance)          # removes a stale file
        if existing is not None and existing != os.getpid():
            out(f"error: newsfeeder already runs for instance {instance.name} (pid {existing})")
            return 1
        try:                                   # O_EXCL: two starters cannot both create the file
            fd = os.open(instance.pidfile, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
        except FileExistsError:
            if existing == os.getpid():
                instance.pidfile.write_text(str(os.getpid()))
                break
            continue
        with os.fdopen(fd, "w") as f:
            f.write(str(os.getpid()))
        break
    else:
        out(f"error: could not take the pidfile of instance {instance.name}")
        return 1
    try:
        return run(instance, out, **kwargs)
    finally:
        _unlink_own_pidfile(instance)


def _unlink_own_pidfile(instance) -> None:
    """Remove the pidfile only when it still holds this process's pid (never another daemon's)."""
    try:
        if int(instance.pidfile.read_text().strip()) == os.getpid():
            instance.pidfile.unlink(missing_ok=True)
    except (OSError, ValueError):
        pass


def is_newsfeeder_process(pid: int) -> bool:
    """True when the command line of `pid` names newsfeeder (a reused pid belongs to something else). Unknown = False."""
    try:
        with open(f"/proc/{pid}/cmdline", "rb") as f:
            cmd = f.read().replace(b"\0", b" ").decode(errors="replace")
    except OSError:
        try:
            cmd = subprocess.run(["ps", "-p", str(pid), "-o", "command="], capture_output=True, text=True, timeout=5).stdout
        except (OSError, subprocess.SubprocessError):
            return False
    return "newsfeeder" in cmd
