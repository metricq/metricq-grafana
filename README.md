![Code style: black](https://img.shields.io/badge/code%20style-black-000000.svg)
# metricq-grafana

A MetricQ sink, which can anwser requests of the grafana-metricq-source.

## Deployment with Docker

### Build an image

The configuration is passed as build arguments:

```
docker build -t metricq-grafana --build-arg metricq_url=amqp://localhost --build-arg wait_for_rabbitmq_url=localhost:5672 .
```

### Create a new container from the image

```
docker run -it --restart=unless-stopped metricq-grafana
```

> For restart policies see: https://docs.docker.com/engine/reference/commandline/run/#restart-policies---restart

## Smoke test

`tests/smoke/` starts a small MetricQ stack (RabbitMQ, CouchDB, manager, `metricq-db-hta`, a source
publishing `smoke.metric`) together with a freshly built `metricq-grafana`, and checks over HTTP that the
metric is found (`/search`), is marked as stored (`/metadata`), and that history requests (`/query`)
return the stored values.

```
tests/smoke/run.sh
```

It needs Docker and publishes only `127.0.0.1:24000` (`SMOKE_GRAFANA_PORT`). The other images are the
published `:edge` images; use `MANAGER_IMAGE` / `DB_HTA_IMAGE` to test a local build. Run it with
`KEEP_STACK=1` to leave the stack up for debugging. If pulling `ghcr.io/metricq/*` fails with `denied`, your
`docker login ghcr.io` has expired: `docker logout ghcr.io`.
