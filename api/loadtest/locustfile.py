"""Load test for the inference API. The HTML report is the SLA record."""


import json
import os
from pathlib import Path

from locust import HttpUser, constant_throughput, events, task

from sla import check_sla as report

PAYMENT = json.loads((Path(__file__).parents[1] / "tools" / "transaction.json").read_text())
SLA = {"p95_ms": 500, "p99_ms": 1000, "failure_ratio": 0.01}


class InferenceUser(HttpUser):
    host = "https://inference.fraudstream.localhost"
    wait_time = constant_throughput(1)

    def on_start(self):
        self.client.auth = (os.environ["GATEWAY_USER"], os.environ["GATEWAY_PASSWORD"])
        self.client.verify = str(Path(__file__).parents[2] / "local-ca.crt")

    @task
    def predict(self):
        self.client.post("/v1/predict", json=PAYMENT, name="POST /v1/predict")


@events.quitting.add_listener
def check_sla(environment, **_):
    report(environment, SLA)
