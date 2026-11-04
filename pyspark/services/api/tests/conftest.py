"""Shared fixtures for the router contract tests.

Each test gets its own `Services`, so there is no global state to reset and no
ordering dependency between cases — the reason routers are built against an
injected container rather than module state.
"""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient
from helpers import ENGINE_TOKEN, EXAMPLES

from control_plane import Settings, create_app
from control_plane.routers import all_routers
from control_plane.stores import InMemoryPipelineRepository, Services


@pytest.fixture
def services() -> Services:
    return Services(
        pipelines=InMemoryPipelineRepository.from_directory(EXAMPLES),
        engine_token=ENGINE_TOKEN,
    )


@pytest.fixture
def client(services: Services):
    with TestClient(create_app(Settings(), all_routers(services))) as test_client:
        yield test_client


@pytest.fixture
def connection(client) -> dict:
    response = client.post(
        "/v1/connections",
        json={
            "name": "oracle_crm",
            "kind": "jdbc",
            "url": "jdbc:oracle:thin:@crm-prod.example.com:1521/CRM",
            "driver": "oracle.jdbc.OracleDriver",
            "description": "CRM read replica",
            "properties": {"user": "etl_reader", "password": "hunter2"},
        },
    )
    assert response.status_code == 201, response.text
    return response.json()
