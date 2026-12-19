# The MongoDB, that the tests needing a real MongoDB (transactions and change streams) run against, locally and in CI.
# scripts/start-test-mongodb.sh builds and starts it. Dependabot keeps the image up to date (.github/dependabot.yml).
# The major version is the one of the development stack of Kraken-WebUI (mongo:9.0).
FROM mongo:9.0.9@sha256:798193aa1672bb8afd04afd2d1cca5db88e9f2f4a269215e984fbb9ecebcdee5

# A single-node replica set, which change streams and transactions need. The start script initiates it.
CMD ["mongod", "--replSet", "rs0", "--bind_ip_all"]
