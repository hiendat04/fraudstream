import sys
from types import ModuleType
from unittest.mock import Mock

import numpy as np
import pytest
from fastapi.testclient import TestClient

from fraudstream_monitoring.live_drift import BATCH_SIZE, REQUEST_EVENT, create_app


@pytest.fixture
def detector_app(tmp_path, monkeypatch):
    reference = tmp_path / "reference.npz"
    np.savez(
        reference,
        features=["amount", "history"],
        values=[[12, np.nan], [20, 3]],
        model_version=4,
        snapshot="snapshot",
    )
    detector = Mock()
    detector.predict.return_value = {"data": {"is_drift": False}}
    factory = Mock(return_value=detector)
    alibi = ModuleType("alibi_detect")
    cd = ModuleType("alibi_detect.cd")
    cd.TabularDrift = factory
    alibi.cd = cd
    monkeypatch.setitem(sys.modules, "alibi_detect", alibi)
    monkeypatch.setitem(sys.modules, "alibi_detect.cd", cd)
    app = create_app(reference)
    np.testing.assert_array_equal(factory.call_args.args[0], [[12, 0, 0, 1], [20, 3, 0, 0]])
    assert factory.call_args.kwargs == {"p_val": 0.05}
    with TestClient(app) as client:
        yield client, detector


def event(event_id, event_type=REQUEST_EVENT):
    return {"ce-type": event_type, "ce-source": "/fraud-detection", "ce-id": event_id}


def test_scores_a_full_batch_once_and_keeps_the_remainder(detector_app):
    client, detector = detector_app
    row = {"history": None, "amount": 12}
    first = {"instances": [row] * (BATCH_SIZE - 1)}
    assert client.post("/", headers=event("first"), json=first).status_code == 204
    detector.predict.assert_not_called()

    second = {"instances": [row, row]}
    assert client.post("/", headers=event("second"), json=second).status_code == 204
    detector.predict.assert_called_once()
    np.testing.assert_array_equal(detector.predict.call_args.args[0], [[12, 0, 0, 1]] * BATCH_SIZE)

    assert client.post("/", headers=event("second"), json=second).status_code == 204
    detector.predict.assert_called_once()
    assert client.post("/", headers=event("third"), json=first).status_code == 204
    assert detector.predict.call_count == 2


@pytest.mark.parametrize("payload", [
    {"instances": []},
    {"instances": [{"amount": 12}]},
    {"instances": [{"amount": [12], "history": [3]}]},
])
def test_ignores_invalid_model_inputs(detector_app, payload):
    client, detector = detector_app
    assert client.post("/", headers=event("invalid"), json=payload).status_code == 204
    detector.predict.assert_not_called()


def test_checks_event_type_and_identity(detector_app):
    client, detector = detector_app
    assert client.post("/", headers=event("response", "response")).status_code == 204
    assert client.post("/", headers={"ce-type": REQUEST_EVENT}).status_code == 400
    detector.predict.assert_not_called()
