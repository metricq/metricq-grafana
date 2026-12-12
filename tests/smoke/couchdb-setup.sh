#!/bin/sh
# Seeds CouchDB for the smoke test: the manager reads the configuration of every
# client from the `config` database and refuses to register unknown tokens.
set -eu

URL=http://admin:admin@couchdb-server:5984

until curl -sf "$URL/_up" >/dev/null; do sleep 1; done

# 412 if it already exists (e.g. on a rerun with kept volumes)
curl -s -X PUT "$URL/config" >/dev/null

put() {
    curl -sf -X PUT "$URL/config/$1" -H 'Content-Type: application/json' -d "$2" >/dev/null
}

# db-hta: store smoke.metric with 1 s resolution, aggregated up to 1000 s
put db-hta-smoke '{
  "threads": 2,
  "type": "file",
  "path": "/var/hta",
  "metrics": {
    "smoke.metric": {
      "mode": "RW",
      "interval_min": 1000000000,
      "interval_max": 1000000000000,
      "interval_factor": 10
    }
  }
}'

put smoke-source '{}'

echo "couchdb seeded"
