from collections.abc import Iterator

import pytest
from fastapi.testclient import TestClient

from webhook_service import receiver, signing
from webhook_service.config import Settings

KEY = signing.decode_secret(signing.new_secret())


@pytest.fixture
def client() -> Iterator[TestClient]:
    state = receiver.app.state
    state.mode, state.signing_keys, state.token, state.received = receiver.Mode.OK, [], None, {}
    yield TestClient(receiver.app)
    state.mode, state.token, state.received = receiver.Mode.OK, None, {}


def test_with_a_token_only_its_holder_can_read_what_arrived_or_change_the_mode(client):
    receiver.app.state.token = "the-token"
    holder = {"Authorization": "Bearer the-token"}

    assert client.get("/received").status_code == 401
    assert client.get("/received", headers={"Authorization": "Bearer guess"}).status_code == 401
    assert client.put("/mode/error").status_code == 401
    assert client.get("/received", headers=holder).json() == {}
    assert client.put("/mode/error", headers=holder).json() == {"mode": "error"}
    # Health checks need no token, nor do webhooks, which have their signatures.
    assert client.get("/health").json() == {"status": "ok"}


def test_it_keeps_only_the_latest_webhooks(client, monkeypatch):
    monkeypatch.setattr(receiver, "MAX_KEPT", 2)

    for webhook_id in ("msg_1", "msg_2", "msg_3", "msg_2"):
        client.post("/webhooks", content=b'{"type": "t"}', headers={"webhook-id": webhook_id})

    kept = client.get("/received").json()
    assert {webhook_id: entry["count"] for webhook_id, entry in kept.items()} == {
        "msg_2": 2,
        "msg_3": 1,
    }


def test_beyond_this_machine_it_needs_secrets_and_a_token():
    assert receiver.unsafe_to_listen("127.0.0.1", [], None) is None
    assert receiver.unsafe_to_listen("localhost", [], None) is None
    assert receiver.unsafe_to_listen("0.0.0.0", [KEY], "token") is None
    assert receiver.unsafe_to_listen("0.0.0.0", [KEY], None).startswith("set RECEIVER_TOKEN to")
    assert receiver.unsafe_to_listen("::", [], "token").startswith("set WEBHOOK_SECRETS to")


def test_it_does_not_start_on_a_public_address_without_them(monkeypatch):
    monkeypatch.delenv("RECEIVER_TOKEN", raising=False)
    monkeypatch.setattr(receiver, "get_settings", lambda: Settings(_env_file=None))
    monkeypatch.setattr(receiver.uvicorn, "run", lambda *a, **k: pytest.fail("it started"))

    with pytest.raises(SystemExit, match="set WEBHOOK_SECRETS and RECEIVER_TOKEN to listen on"):
        receiver.main(["--host", "0.0.0.0"])
