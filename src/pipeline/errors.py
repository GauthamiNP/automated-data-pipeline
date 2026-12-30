"""Errors, split by the only question a scheduler has: is it worth trying again?"""


class TransientError(Exception):
    """Timeouts, 429s and 5xx responses. Retrying may work."""


class PermanentError(Exception):
    """Bad requests, or data that breaks its contract. Retrying gives the same answer."""


class QualityGateError(Exception):
    """Too little data arrived to publish."""
