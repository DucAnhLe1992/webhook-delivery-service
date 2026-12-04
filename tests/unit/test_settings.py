import pytest
from pydantic import ValidationError

from webhook_service.config import Settings


def test_retention_may_not_be_shorter_than_the_idempotency_window():
    with pytest.raises(ValidationError, match="RETENTION_DAYS must be at least"):
        Settings(_env_file=None, idempotency_window_days=7, retention_days=6)

    assert Settings(_env_file=None, idempotency_window_days=7, retention_days=7)
