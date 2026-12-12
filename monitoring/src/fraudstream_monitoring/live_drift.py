"""Run Alibi drift checks on batches of KServe requests."""

import logging
from collections import OrderedDict

import numpy as np
from fastapi import FastAPI, Request, Response

REQUEST_EVENT = "org.kubeflow.serving.inference.request"
BATCH_SIZE = 100
log = logging.getLogger("uvicorn.error")


def detector_inputs(values: np.ndarray) -> np.ndarray:
    missing = ~np.isfinite(values)
    return np.concatenate((np.where(missing, 0, values), missing), axis=1)


def create_app(reference_path="/reference/reference.npz") -> FastAPI:
    from alibi_detect.cd import TabularDrift

    with np.load(reference_path, allow_pickle=False) as reference:
        names = reference["features"].tolist()
        values = reference["values"]
        version = reference["model_version"].item()
        snapshot = reference["snapshot"].item()
    detector = TabularDrift(detector_inputs(values), p_val=0.05)
    log.info("Alibi reference model=%s snapshot=%s rows=%d", version, snapshot, len(values))

    rows = []
    delivered = OrderedDict()
    app = FastAPI()

    @app.post("/", status_code=204)
    async def receive(request: Request):
        if request.headers.get("ce-type") != REQUEST_EVENT:
            return Response(status_code=204)
        key = (request.headers.get("ce-source"), request.headers.get("ce-id"))
        if not all(key):
            return Response(status_code=400)
        try:
            instances = (await request.json())["instances"]
            if not isinstance(instances, list) or not 1 <= len(instances) <= 5000:
                raise ValueError("invalid batch size")
            incoming = np.asarray([[row[name] for name in names] for row in instances], dtype=float)
            if incoming.shape != (len(instances), len(names)):
                raise ValueError("expected scalar features")
        except (ValueError, KeyError, TypeError, OverflowError):
            log.warning("Ignored a KServe request with invalid detector inputs")
            return Response(status_code=204)

        # Knative can redeliver events. Commit the in-memory batch only after scoring succeeds.
        if key not in delivered:
            pending = rows + incoming.tolist()
            complete = len(pending) // BATCH_SIZE * BATCH_SIZE
            for offset in range(0, complete, BATCH_SIZE):
                batch = detector_inputs(np.asarray(pending[offset:offset + BATCH_SIZE]))
                result = detector.predict(batch, return_p_val=False, return_distance=False)["data"]
                log.info("Alibi live drift rows=%d is_drift=%s", BATCH_SIZE, bool(result["is_drift"]))
            rows[:] = pending[complete:]
            delivered[key] = None
            if len(delivered) > 8192:
                delivered.popitem(last=False)
        return Response(status_code=204)

    return app
