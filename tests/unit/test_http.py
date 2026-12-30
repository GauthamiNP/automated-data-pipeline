import pytest
import requests

from pipeline.errors import PermanentError, TransientError
from pipeline.http import get


class FakeSession:
    def __init__(self, outcome):
        self.outcome = outcome

    def get(self, url, **kwargs):
        if isinstance(self.outcome, Exception):
            raise self.outcome
        response = requests.Response()
        response.status_code = self.outcome
        response._content = b""
        return response


@pytest.mark.parametrize("status", [200, 304, 404])
def test_expected_answers_are_returned(status):
    assert get(FakeSession(status), "http://x").status_code == status


@pytest.mark.parametrize("outcome", [429, 500, 503, requests.ConnectionError(), requests.Timeout()])
def test_passing_trouble_is_transient(outcome):
    with pytest.raises(TransientError):
        get(FakeSession(outcome), "http://x")


@pytest.mark.parametrize("status", [400, 401, 403])
def test_our_own_mistakes_are_permanent(status):
    with pytest.raises(PermanentError):
        get(FakeSession(status), "http://x")
