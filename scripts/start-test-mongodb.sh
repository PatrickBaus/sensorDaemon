#!/usr/bin/env bash
# Start a single-node MongoDB replica set in Docker for the tests that need a real MongoDB (transactions and change
# streams), and print its URI. The CI workflows use it as well.
#
#   export KRAKEN_TEST_MONGODB_URI="$(scripts/start-test-mongodb.sh)"
#   pytest
#   docker rm -f kraken-test-mongodb
#
# The data is kept in memory (tmpfs) and lost, when the container is removed. Set KRAKEN_TEST_MONGODB_PORT to use
# another port than 27017 on the loopback interface.
set -euo pipefail

# The MongoDB release, that Kraken is tested against: the major version of the development stack of Kraken-WebUI
# (mongo:9.0), pinned by digest
IMAGE="mongo:9.0.8@sha256:f3ab7aaf2a3e69494655e418eb450569a0bb6a1a913c3dc624245a0000bfaf4b"
CONTAINER="kraken-test-mongodb"
PORT="${KRAKEN_TEST_MONGODB_PORT:-27017}"
REPLICA_SET="rs0"
TIMEOUT=60 # in s

# Start from a fresh database. The name belongs to this script.
docker rm --force "${CONTAINER}" > /dev/null 2>&1 || true

# A service container of GitHub Actions cannot pass arguments to mongod, so the replica set is started here.
# The member is announced as 127.0.0.1:<port>, the address the tests connect to, so the port is the same inside and
# outside of the container.
docker run --detach --name "${CONTAINER}" \
    --publish "127.0.0.1:${PORT}:${PORT}" \
    --tmpfs /data/db \
    "${IMAGE}" \
    mongod --replSet "${REPLICA_SET}" --bind_ip_all --port "${PORT}" > /dev/null

mongosh() {
    # DO_NOT_TRACK: no telemetry of mongosh
    docker exec --env DO_NOT_TRACK=1 "${CONTAINER}" mongosh --quiet --port "${PORT}" --eval "$1"
}

# Initiate the replica set, once mongod accepts connections, then wait until the node is the primary and accepts
# writes.
deadline=$((SECONDS + TIMEOUT))
until mongosh "
    try {
        rs.status();
    } catch (error) {
        rs.initiate({_id: '${REPLICA_SET}', members: [{_id: 0, host: '127.0.0.1:${PORT}'}]});
    }
    if (!db.hello().isWritablePrimary) { quit(1); }
" > /dev/null 2>&1; do
    if [ "$(docker inspect --format '{{.State.Running}}' "${CONTAINER}")" != "true" ]; then
        echo "MongoDB exited:" >&2
        docker logs "${CONTAINER}" >&2
        exit 1
    fi
    if [ "${SECONDS}" -ge "${deadline}" ]; then
        echo "The MongoDB replica set did not become primary within ${TIMEOUT} s:" >&2
        docker logs "${CONTAINER}" >&2
        exit 1
    fi
    sleep 1
done

echo "MongoDB $(mongosh 'db.version()') is running as the primary of the replica set ${REPLICA_SET}." >&2
echo "mongodb://127.0.0.1:${PORT}/?replicaSet=${REPLICA_SET}"
