import pytest
from pydantic import ValidationError

from webhook_service.config import Settings


def test_retention_may_not_be_shorter_than_the_idempotency_window():
    with pytest.raises(ValidationError, match="RETENTION_DAYS must be at least"):
        Settings(_env_file=None, idempotency_window_days=7, retention_days=6)

    assert Settings(_env_file=None, idempotency_window_days=7, retention_days=7)


@pytest.mark.parametrize("scheme", ["postgresql", "postgres", "postgresql+psycopg"])
def test_a_database_url_as_hosts_give_it_is_opened_with_psycopg(scheme):
    query = "?sslmode=require&channel_binding=require"
    url = f"{scheme}://app:secret@ep-name-123.eu-central-1.aws.neon.tech/neondb{query}"

    settings = Settings(_env_file=None, database_url=url)

    assert str(settings.database_url) == (
        f"postgresql+psycopg://app:secret@ep-name-123.eu-central-1.aws.neon.tech/neondb{query}"
    )


def test_the_settings_do_not_print_the_database_password():
    # As a failing test prints them, or a debugger shows them.
    settings = Settings(_env_file=None, database_url="postgresql://app:s3cret-pw@db.example/app")

    assert "s3cret-pw" not in f"{settings!r} {settings}"
    assert settings.database_url.hosts()[0]["password"] == "s3cret-pw"
