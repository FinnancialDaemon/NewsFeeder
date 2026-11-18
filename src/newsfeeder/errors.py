"""Errors of the news feeder. The message is always safe to show to the user (never a secret)."""


class NewsFeederError(Exception):
    """Base class: a condition the feeder knows how to report."""


class ConfigError(NewsFeederError):
    """Bad or missing configuration, or an unsafe environment."""


class AuthError(NewsFeederError):
    """Token problem; the message is safe to show (never contains a secret)."""


class FeedError(NewsFeederError):
    """A source could not be fetched or parsed."""


# Mechanism bound on any fetch interval (labelled constants, not a policy): the user picks the value inside it.
MIN_INTERVAL_S, MAX_INTERVAL_S = 1.0, 365 * 86400.0


def check_interval(value, what="interval") -> float:
    """The interval as a float, or ConfigError unless it is a finite number from 1 second to 1 year."""
    import math
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ConfigError(f"{what} must be a number of seconds")
    v = float(value)
    if not math.isfinite(v) or not MIN_INTERVAL_S <= v <= MAX_INTERVAL_S:
        raise ConfigError(f"{what} must be a finite number of seconds from {int(MIN_INTERVAL_S)} to {int(MAX_INTERVAL_S)} (one year)")
    return v
