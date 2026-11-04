"""Errors of the news feeder. The message is always safe to show to the user (never a secret)."""


class NewsFeederError(Exception):
    """Base class: a condition the feeder knows how to report."""


class ConfigError(NewsFeederError):
    """Bad or missing configuration, or an unsafe environment."""


class AuthError(NewsFeederError):
    """Token problem; the message is safe to show (never contains a secret)."""


class FeedError(NewsFeederError):
    """A source could not be fetched or parsed."""
