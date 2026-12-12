"""Minimal MetricQ source for the smoke test: publishes `smoke.metric` once per second."""

import asyncio
import os

import metricq

METRIC = "smoke.metric"


class SmokeSource(metricq.Source):
    async def connect(self) -> None:
        await super().connect()
        await self.declare_metrics({METRIC: {"rate": 1.0, "unit": "kittens"}})

    async def task(self) -> None:
        value = 0.0
        while True:
            await self.send(METRIC, metricq.Timestamp.now(), value)
            value += 1.0
            await asyncio.sleep(1)


if __name__ == "__main__":
    SmokeSource("smoke-source", os.environ["METRICQ_URL"]).run()
