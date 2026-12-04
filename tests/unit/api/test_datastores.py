from unittest.mock import Mock

import pytest
from fastapi.testclient import TestClient

from datastore_api.adapter import db
from datastore_api.adapter.auth.dependencies import (
    authorize_api_key,
    authorize_data_administrator,
    authorize_datastore_provisioner,
)
from datastore_api.adapter.db.models import Datastore, UserInfo
from datastore_api.api.common import dependencies
from datastore_api.api.jobs.models import NewJobResponse
from datastore_api.common.exceptions import DatastoreNotFoundException
from datastore_api.main import app

DATASTORE = Datastore(
    datastore_id=1,
    rdn="no.dev.test",
    description="Datastore for testing",
    directory="tests/resources/test_datastore",
    name="Test datastore",
    bump_enabled=False,
)

NEW_DATASTORE_REQUEST = {
    "rdn": "no.new.testdatastore",
    "description": "new testdatastore",
    "name": "NEW TESTDATASTORE",
}

USER_INFO_DICT = {
    "userId": "123-123-123",
    "firstName": "Data",
    "lastName": "Admin",
}
USER_INFO = UserInfo(**USER_INFO_DICT)


@pytest.fixture
def mock_db_client():
    mock = Mock()
    mock.get_datastore = Mock(side_effect=lambda datastore_id: DATASTORE)
    mock.get_datastores = Mock(side_effect=lambda: [DATASTORE])
    return mock


@pytest.fixture
def mock_auth_deps():
    return {
        "datastore_provisioner": Mock(return_value=USER_INFO),
        "api_key": Mock(return_value=None),
    }


@pytest.fixture
def mock_admin_auth_deps():
    return {
        "data_administrator": Mock(return_value=None),
    }


@pytest.fixture
def client(mock_db_client, mock_auth_deps, mock_admin_auth_deps):
    app.dependency_overrides[db.get_database_client] = lambda: mock_db_client
    app.dependency_overrides[dependencies.get_datastore_id] = lambda: 1
    app.dependency_overrides[authorize_datastore_provisioner] = lambda: (
        mock_auth_deps["datastore_provisioner"]()
    )
    app.dependency_overrides[authorize_api_key] = lambda: mock_auth_deps[
        "api_key"
    ]()
    app.dependency_overrides[authorize_data_administrator] = lambda: (
        mock_admin_auth_deps["data_administrator"]()
    )
    yield TestClient(app, raise_server_exceptions=False)
    app.dependency_overrides.clear()


def test_get_datastore(client, mock_auth_deps):
    response = client.get(
        "/datastores/no.dev.test", headers={"X-Request-ID": "abc123"}
    )
    mock_auth_deps["datastore_provisioner"].assert_called_once()
    assert response.status_code == 200
    assert response.json() == DATASTORE.model_dump()


def test_get_datastores(client, mock_auth_deps):
    response = client.get("/datastores", headers={"X-Request-ID": "abc123"})
    mock_auth_deps["datastore_provisioner"].assert_called_once()
    assert response.status_code == 200
    assert response.json() == [DATASTORE.model_dump()]


def test_create_new_datastore(client, mock_auth_deps, monkeypatch):
    monkeypatch.setattr(
        "datastore_api.api.datastores.create_new_datastore",
        lambda *_: NewJobResponse(status="queued", msg="CREATED", job_id="123"),
    )
    response = client.post("/datastores", json=NEW_DATASTORE_REQUEST)
    mock_auth_deps["datastore_provisioner"].assert_called_once()
    assert response.status_code == 200


def test_unhandled_exception_returns_500(client, monkeypatch):
    def raise_unhandled_exception(*_args, **_kwargs):
        raise RuntimeError("Unexpected failure")

    monkeypatch.setattr(
        "datastore_api.api.datastores.create_new_datastore",
        raise_unhandled_exception,
    )

    response = client.post("/datastores", json=NEW_DATASTORE_REQUEST)

    assert response.status_code == 500
    assert response.json() == {
        "type": "SYSTEM_ERROR",
        "code": 202,
        "message": "An unexpected system error occured.",
    }


def test_get_datastores_rdns(client):
    response = client.get(
        "/datastores/rdns", headers={"X-Request-ID": "abc123"}
    )
    assert response.status_code == 200
    assert response.json() == ["no.dev.test"]


def test_get_datastore_directory(client, mock_auth_deps):
    response = client.get(
        "/datastores/no.dev.test/directory",
        headers={"X-Request-ID": "abc123"},
    )
    mock_auth_deps["api_key"].assert_called_once()
    assert response.status_code == 200
    assert response.json() == DATASTORE.directory


def test_delete_datastore(client, mock_auth_deps):
    response = client.delete("/datastores/no.dev.test")
    mock_auth_deps["datastore_provisioner"].assert_called_once()
    assert response.status_code == 200


def test_update_bump_enabled_true(client, mock_db_client):
    response = client.put(
        "/datastores/no.dev.test/bump-enabled",
        json={"bumpEnabled": True},
    )
    mock_db_client.update_bump_enabled.assert_called_once_with(1, True)
    assert response.status_code == 200


def test_update_bump_enabled_false(client, mock_db_client):
    response = client.put(
        "/datastores/no.dev.test/bump-enabled",
        json={"bumpEnabled": False},
    )
    mock_db_client.update_bump_enabled.assert_called_once_with(1, False)
    assert response.status_code == 200


def test_update_bump_enabled_missing_field(client):
    response = client.put(
        "/datastores/no.dev.test/bump-enabled",
        json={},
    )
    assert response.status_code == 400


def test_update_bump_enabled_datastore_not_found(client, mock_db_client):
    mock_db_client.update_bump_enabled.side_effect = DatastoreNotFoundException(
        "No active datastore found"
    )
    response = client.put(
        "/datastores/no.dev.test/bump-enabled",
        json={"bumpEnabled": False},
    )
    assert response.status_code == 404


def test_get_bump_enabled(client, mock_admin_auth_deps):
    response = client.get("/datastores/no.dev.test/bump-enabled")
    mock_admin_auth_deps["data_administrator"].assert_called_once()
    assert response.status_code == 200
    assert response.json() is False


def test_get_bump_enabled_true(client, mock_db_client):
    mock_db_client.get_datastore.side_effect = lambda _: DATASTORE.model_copy(
        update={"bump_enabled": True}
    )
    response = client.get("/datastores/no.dev.test/bump-enabled")
    assert response.status_code == 200
    assert response.json() is True
