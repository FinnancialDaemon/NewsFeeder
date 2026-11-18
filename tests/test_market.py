"""Market clock: pure phase function (DST, weekends, holidays, early closes), stored settings on both backends, the CLI,
the crawler's cadence at phase changes, and the quiet exit on a broken pipe."""
from datetime import datetime, timedelta, timezone

import pytest

from newsfeeder import cli as news_cli, market
from newsfeeder.clock import FakeClock
from newsfeeder.config import get_instance
from newsfeeder.crawler import Crawler, SourceConfig
from newsfeeder.sources import Response
from newsfeeder.store import NewsStore

pytestmark = pytest.mark.unit
S = market.MarketSettings(holidays=market.EXAMPLE_HOLIDAYS)
U = lambda *a: datetime(*a, tzinfo=timezone.utc)


def test_phase_standard_window_winter_and_summer_dst():
    # Mon 2026-11-02, EST (UTC-5): standard 08:30-16:00 NY = 13:30-21:00 UTC
    assert market.phase(U(2026, 11, 2, 13, 29), S) == (market.OFFHOURS, U(2026, 11, 2, 13, 30))
    assert market.phase(U(2026, 11, 2, 13, 30), S) == (market.STANDARD, U(2026, 11, 2, 21, 0))
    assert market.phase(U(2026, 11, 2, 21, 0), S)[0] == market.OFFHOURS
    # Mon 2026-07-06, EDT (UTC-4): 12:30-20:00 UTC (no fixed hours)
    assert market.phase(U(2026, 7, 6, 12, 29), S)[0] == market.OFFHOURS
    assert market.phase(U(2026, 7, 6, 12, 30), S) == (market.STANDARD, U(2026, 7, 6, 20, 0))


def test_weekend_holiday_and_early_close():
    sat = market.phase(U(2026, 11, 7, 15, 0), S)
    assert sat == (market.OFFHOURS, U(2026, 11, 9, 13, 30))                   # next change: Monday 08:30 NY
    assert market.phase(U(2026, 11, 26, 15, 0), S)[0] == market.OFFHOURS      # Thanksgiving
    assert market.phase(U(2026, 11, 26, 15, 0), S)[1] == U(2026, 11, 27, 13, 30)
    assert market.phase(U(2026, 11, 27, 17, 59), S) == (market.STANDARD, U(2026, 11, 27, 18, 0))   # early close 13:00 NY
    assert market.phase(U(2026, 11, 27, 18, 0), S)[0] == market.OFFHOURS


def test_other_zone_and_zero_lead():
    s = market.MarketSettings(tz="Europe/Madrid", open="09:00", close="17:30", lead_minutes=0)
    assert market.phase(U(2026, 1, 5, 8, 0), s) == (market.STANDARD, U(2026, 1, 5, 16, 30))


def test_validation():
    for bad in (dict(tz="Mars/Base"), dict(open="9:30"), dict(close="09:00"), dict(lead_minutes=-1), dict(lead_minutes=571), dict(offhours_interval_s=0)):
        with pytest.raises(ValueError):
            market.validate(market.MarketSettings(**bad))
    with pytest.raises(ValueError):
        market.validate(market.MarketSettings(holidays=(market.Holiday("2026-12-24", "early", "17:00"),)))


def test_effective_interval_never_faster_than_own():
    assert market.effective_interval(900, market.STANDARD, S) == 900
    assert market.effective_interval(900, market.OFFHOURS, S) == 3600
    assert market.effective_interval(7200, market.OFFHOURS, S) == 7200


def test_settings_on_both_backends(make_store, store_kind):
    store = make_store(store_kind, FakeClock())
    assert market.load(store).tz == "America/New_York" and not market.holidays_stored(store)
    store.set_setting(market.TZ_KEY, "Europe/Madrid", actor="t", reason="t")
    store.set_setting(market.HOLIDAYS_KEY, [{"day": "2026-11-03", "kind": "closed", "close": None, "name": ""}], actor="t", reason="t")
    m = market.load(store)
    assert m.tz == "Europe/Madrid" and [h.day for h in m.holidays] == ["2026-11-03"] and market.holidays_stored(store)


def test_key_names_match_datafeeder():
    assert market.SIMPLE_KEYS == ("market.tz", "market.open", "market.close", "market.lead_minutes", "market.offhours_interval_s")
    assert market.HOLIDAYS_KEY == "market.holidays"


def test_old_keys_are_read_as_fallback_and_new_keys_win(make_store, store_kind):
    store = make_store(store_kind, FakeClock())
    for k, v in (("market_tz", "Europe/Madrid"), ("market_lead_min", 30), ("market_offhours_interval_s", 7200),
                 ("market_holidays", [{"date": "2026-11-03", "kind": "early", "close": "12:00", "note": "old"}])):
        store.set_setting(k, v, actor="t", reason="t")
    m = market.load(store)
    assert (m.tz, m.lead_minutes, m.offhours_interval_s) == ("Europe/Madrid", 30, 7200.0)
    assert m.holidays == (market.Holiday("2026-11-03", "early", "12:00", "old"),)
    store.set_setting("market.tz", "Asia/Tokyo", actor="t", reason="t")
    assert market.load(store).tz == "Asia/Tokyo"
    market.reset_holidays(store, actor="t", reason="t")
    assert not market.holidays_stored(store)


def test_holiday_json_shape(make_store, store_kind):
    store = make_store(store_kind, FakeClock())
    market.add_holiday(store, "2026-11-03", "early", "12:00", "x", actor="t", reason="t")
    raw = store.get_setting("market.holidays")
    assert {"day": "2026-11-03", "kind": "early", "close": "12:00", "name": "x"} in raw
    assert {"day": "2026-11-26", "kind": "closed", "close": None, "name": "Thanksgiving Day"} in raw


# ---- crawler cadence ---------------------------------------------------------------------------------------
RSS = "<rss><channel><item><title>x</title><link>https://x.test/a</link></item></channel></rss>"


class F:
    def __init__(self):
        self.calls = 0

    def fetch(self, req, validators=None):
        self.calls += 1
        return Response(200, RSS)


def crawler(tmp_path, start, interval=900):
    clock = FakeClock(start)
    store = NewsStore(tmp_path / "n.db", clock)
    f = F()
    cfg = SourceConfig("a", "rss", {"url": "https://x.test/feed"}, interval, True)
    return Crawler(store, f, clock, [cfg], {}, rng=lambda: 0.0, market=S), f, clock, store


def test_offhours_slow_then_standard_resumes_at_phase_change(tmp_path):
    c, f, clock, store = crawler(tmp_path, U(2026, 11, 2, 12, 0))     # 07:00 NY, off hours
    c.tick()
    assert f.calls == 1
    clock.advance(seconds=1800)                                        # 07:30: own interval passed, off-hours not
    c.tick()
    assert f.calls == 1
    clock.advance(seconds=3600 - 1800 + 1)                             # 08:00 NY: hourly off-hours interval passed? yes
    c.tick()
    assert f.calls == 2
    clock.advance(seconds=1800)                                        # 08:30 NY: standard now, last run 08:00 +900 s passed
    c.tick()
    assert f.calls == 3
    clock.advance(seconds=901)                                         # standard cadence of 900 s
    c.tick()
    assert f.calls == 4
    store.close()


def test_phase_change_does_not_wait_out_the_long_offhours_delay(tmp_path):
    c, f, clock, store = crawler(tmp_path, U(2026, 11, 2, 12, 20))    # 07:20 NY
    c.tick()
    clock.advance(minutes=70)                                          # 08:30 NY, standard; only 70 min since last run
    c.tick()
    assert f.calls == 2
    clock.advance(seconds=899)
    c.tick()
    assert f.calls == 2
    store.close()


def test_slow_source_keeps_own_interval_off_hours(tmp_path):
    c, f, clock, store = crawler(tmp_path, U(2026, 11, 7, 12, 0), interval=7200)   # Saturday
    c.tick()
    clock.advance(seconds=3700)
    c.tick()
    assert f.calls == 1
    clock.advance(seconds=3600)
    c.tick()
    assert f.calls == 2
    store.close()


# ---- CLI --------------------------------------------------------------------------------------------------
@pytest.fixture
def inst(temp_home):
    return get_instance("paper", temp_home)


def cli(inst, *argv, clock=None):
    lines = []
    code = news_cli.run(news_cli.build_parser().parse_args(list(argv)), inst, out=lambda t="": lines.append(str(t)),
                        clock=clock or FakeClock(U(2026, 11, 2, 15, 0)))
    return code, "\n".join(lines)


def test_cli_market_show_set_and_status(inst):
    code, text = cli(inst, "market", "show")
    assert code == 0 and "America/New_York" in text and "now: standard" in text and "example, not a recommendation" in text
    code, text = cli(inst, "market", "set", "--lead-minutes", "30", "--offhours-interval", "7200")
    assert code == 0 and "30 min" in text and "7200s" in text
    code, text = cli(inst, "market", "set", "--tz", "Nowhere/X")
    assert code == 1 and "unknown time zone" in text
    assert cli(inst, "market", "set")[0] == 2
    code, text = cli(inst, "status")
    assert "market: standard" in text and "7200s" in text


def test_cli_holidays_add_rm_list(inst):
    code, text = cli(inst, "market", "holidays", "list")
    assert "2026-11-26" in text and "example, not a recommendation" in text
    assert cli(inst, "market", "holidays", "add", "2026-11-03", "--kind", "closed", "--name", "test")[0] == 0
    assert cli(inst, "market", "holidays", "add", "2026-11-04", "--kind", "early", "--close", "12:00")[0] == 0
    code, text = cli(inst, "market", "holidays", "list")
    assert "2026-11-03" in text and "early close 12:00" in text and "example" not in text and "2026-11-26" in text
    assert cli(inst, "market", "holidays", "rm", "2026-11-03")[0] == 0
    assert cli(inst, "market", "holidays", "rm", "2026-11-03")[0] == 1
    assert cli(inst, "market", "holidays", "add", "2026-13-40", "--kind", "closed")[0] == 1
    assert cli(inst, "market", "holidays", "add", "2026-11-06", "--kind", "early")[0] == 1      # early needs --close
    assert cli(inst, "market", "holidays", "add", "2026-11-05", "--kind", "early", "--close", "20:00")[0] == 1
    assert "stored list" in cli(inst, "market", "holidays", "list")[1]
    assert "2026-11-26" in cli(inst, "market", "holidays", "examples")[1]
    assert cli(inst, "market", "holidays", "reset")[0] == 0
    assert "example, not a recommendation" in cli(inst, "market", "holidays", "list")[1]
    # a holiday added today makes the clock off hours
    cli(inst, "market", "holidays", "add", "2026-11-02", "--kind", "closed")
    assert "now: offhours" in cli(inst, "market", "show")[1]


def test_broken_pipe_exits_quietly(inst, capsys):
    def broken(text=""):
        raise BrokenPipeError()
    assert news_cli.main(["--home", str(inst.home), "--instance", "paper", "market", "show"], out=broken) == 0
    assert "Traceback" not in capsys.readouterr().err


def test_status_labels_backend_by_kind(inst):
    code, text = cli(inst, "status")
    assert text.startswith("storage: sqlite (news.db);")


@pytest.mark.parametrize("bad", [float("inf"), float("nan"), 1e12, 0])
def test_offhours_interval_must_be_finite_and_bounded(bad):
    from dataclasses import replace
    with pytest.raises(market.MarketError):
        market.validate(replace(market.MarketSettings(), offhours_interval_s=bad))
