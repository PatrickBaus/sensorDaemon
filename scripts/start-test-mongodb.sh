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

# The image and the command of mongod are in tests/mongodb/Dockerfile, so that Dependabot keeps the image up to date
DOCKERFILE_DIR="$(dirname "$0")/../tests/mongodb"
IMAGE="kraken-test-mongodb"
CONTAINER="kraken-test-mongodb"
PORT="${KRAKEN_TEST_MONGODB_PORT:-27017}"
REPLICA_SET="rs0" # as in the Dockerfile
TIMEOUT=60 # in s

docker build --quiet --tag "${IMAGE}" "${DOCKERFILE_DIR}" > /dev/null

# Start from a fresh database. The name belongs to this script.
docker rm --force "${CONTAINER}" > /dev/null 2>&1 || true

# mongod listens on 27017 inside of the container. The tests connect directly to the published port, without the
# discovery of the replica set, which would use the address of the member inside of the container.
docker run --detach --name "${CONTAINER}" \
    --publish "127.0.0.1:${PORT}:27017" \
    --tmpfs /data/db \
    "${IMAGE}" > /dev/null

mongosh() {
    # DO_NOT_TRACK: no telemetry of mongosh
    # HOME: the image sets HOME=/data/db, so mongosh would write its state to /data/db/.mongodb, while the entrypoint
    # of the image still changes the owner of the files in /data/db. A file, that mongosh removes meanwhile, makes the
    # entrypoint fail ("chown: cannot dereference ...") and the container exit.
    docker exec --env DO_NOT_TRACK=1 --env HOME=/tmp "${CONTAINER}" mongosh --quiet --eval "$1"
}

# Initiate the replica set, once mongod accepts connections, then wait until the node is the primary and accepts
# writes.
deadline=$((SECONDS + TIMEOUT))
until mongosh "
    try {
        rs.status();
    } catch (error) {
        rs.initiate({_id: '${REPLICA_SET}', members: [{_id: 0, host: '127.0.0.1:27017'}]});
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
echo "mongodb://127.0.0.1:${PORT}/?directConnection=true"
