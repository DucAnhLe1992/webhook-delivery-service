import pytest

from webhook_service import api_and_worker, server


def test_the_api_listens_on_the_port_the_host_gives_in_port(monkeypatch):
    monkeypatch.setenv("PORT", "10000")
    options = {}
    monkeypatch.setattr(server.uvicorn, "run", lambda app, **given: options.update(given))

    server.main([])

    assert options["port"] == 10000


def test_so_does_the_api_beside_a_worker(monkeypatch):
    monkeypatch.setenv("PORT", "10000")
    started = {}
    monkeypatch.setattr(api_and_worker, "supervise", lambda commands: started.update(commands))

    with pytest.raises(SystemExit):
        api_and_worker.main(["--host", "0.0.0.0"])

    assert started["API"][-4:] == ["--host", "0.0.0.0", "--port", "10000"]
