"""Shared fixtures for the API tests.

Each fake stands in for something outside this code: Feast, KServe or Redis.
"""

import os

import pytest
from fastapi.testclient import TestClient
from hypothesis import settings as hypothesis_settings

from fraudstream_api.context.app import create_app as create_context_app
from fraudstream_api.context.settings import Settings as ContextSettings
from fraudstream_api.inference.app import create_app as create_inference_app
from fraudstream_api.inference.settings import Settings as InferenceSettings

from tests.test_context_app import FakeStores
from tests.test_inference_app import PAYMENT, FakeModel, FakeReader

hypothesis_settings.register_profile("dev", max_examples=100, deadline=None)
hypothesis_settings.register_profile(
    "thorough", max_examples=1000, deadline=None, derandomize=True
)
hypothesis_settings.load_profile(os.environ.get("HYPOTHESIS_PROFILE", "dev"))


@pytest.fixture
def payment() -> dict:
    return dict(PAYMENT)


@pytest.fixture
def inference_settings() -> InferenceSettings:
    return InferenceSettings(postgres_user="u", postgres_password="p", app_version="test")


@pytest.fixture
def fake_reader() -> FakeReader:
    return FakeReader()


@pytest.fixture
def fake_model() -> FakeModel:
    return FakeModel()


@pytest.fixture
def inference_client(inference_settings, fake_reader, fake_model):
    app = create_inference_app(
        inference_settings, reader=fake_reader, model=fake_model
    )
    with TestClient(app) as client:
        yield client


@pytest.fixture
def context_settings() -> ContextSettings:
    return ContextSettings(
        postgres_user="u", postgres_password="p", pgvector_user="v", pgvector_password="w",
        app_version="test",
    )


@pytest.fixture
def fake_stores() -> FakeStores:
    return FakeStores()


@pytest.fixture
def context_client(context_settings, fake_stores):
    with TestClient(create_context_app(context_settings, stores=fake_stores)) as client:
        yield client
