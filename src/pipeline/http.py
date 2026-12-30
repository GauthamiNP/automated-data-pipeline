"""One GET helper that sorts every outcome into data, transient or permanent."""

import requests

from pipeline.errors import PermanentError, TransientError

TIMEOUT = (10, 60)
RETRYABLE = {408, 425, 429, 500, 502, 503, 504}


def get(session: requests.Session, url: str, **kwargs) -> requests.Response:
    """Return a 2xx, 304 or 404 response. Raise for everything else."""
    try:
        response = session.get(url, timeout=TIMEOUT, **kwargs)
    except (
        requests.ConnectionError,
        requests.Timeout,
        requests.exceptions.ChunkedEncodingError,
    ) as e:
        raise TransientError(f"{type(e).__name__} for {url}") from e
    if response.ok or response.status_code in (304, 404):
        return response
    message = f"HTTP {response.status_code} for {url}: {response.text[:200]}"
    if response.status_code in RETRYABLE:
        raise TransientError(message)
    raise PermanentError(message)
