# The MongoDB, that the tests needing a real MongoDB (transactions and change streams) run against, locally and in CI.
# scripts/start-test-mongodb.sh builds and starts it. Dependabot keeps the image up to date (.github/dependabot.yml).
# The major version is the one of the development stack of Kraken-WebUI (mongo:9.0).
FROM mongo:9.0.8@sha256:f3ab7aaf2a3e69494655e418eb450569a0bb6a1a913c3dc624245a0000bfaf4b

# A single-node replica set, which change streams and transactions need. The start script initiates it.
CMD ["mongod", "--replSet", "rs0", "--bind_ip_all"]
