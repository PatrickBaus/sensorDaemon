[![GitHub release](https://img.shields.io/github/release/PatrickBaus/sensorDaemon.svg)](https://github.com/PatrickBaus/sensorDaemon/releases/latest)
[![CI](https://github.com/PatrickBaus/sensorDaemon/actions/workflows/ci.yml/badge.svg)](https://github.com/PatrickBaus/sensorDaemon/actions/workflows/ci.yml)
[![Update Python](https://github.com/PatrickBaus/sensorDaemon/actions/workflows/update-python.yml/badge.svg)](https://github.com/PatrickBaus/sensorDaemon/actions/workflows/update-python.yml)
[![Coverage](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/PatrickBaus/sensorDaemon/python-coverage-comment-action-data/endpoint.json)](https://github.com/PatrickBaus/sensorDaemon/tree/python-coverage-comment-action-data)
[![code style](https://img.shields.io/badge/code%20style-black-000000.svg)](https://github.com/psf/black)
[![License: GPL v3](https://img.shields.io/badge/License-GPL%20v3-blue.svg)](LICENSE)
[![Docker](https://img.shields.io/badge/docker-%230db7ed.svg?style=flat&logo=docker&logoColor=white)](https://github.com/PatrickBaus/sensorDaemon/pkgs/container/sensordaemon)
# LabKraken Sensor Daemon
`LabKraken` is a logging daemon for lab applications. It reads sensors commonly found in laboratories:
 * [Tinkerforge](https://www.tinkerforge.com/en/shop/bricklets.html) sensors
 * [Labnodes](https://github.com/TU-Darmstadt-APQ/Labnode_PID)
 * SCPI-enabled devices via GPIB or Ethernet

and publishes their data via [MQTT](https://en.wikipedia.org/wiki/MQTT). Used with a datalogger like the
[Kraken Logger](https://github.com/PatrickBaus/database_logger) and a data visualisation frontend like
[Grafana](https://grafana.com/grafana/) it allows precise monitoring of labs and experiments in real time.

`LabKraken` is written in Python using [asyncio](https://docs.python.org/3/library/asyncio.html) and runs on both large
scale servers and small [Raspberry Pis](https://www.raspberrypi.com/). The hosts and sensors it reads are configured in
a [MongoDB](https://www.mongodb.com/) database. Changes of the configuration take effect at once.

<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->

## Contents

- [Deployment](#deployment)
- [Configuration](#configuration)
- [MQTT topics](#mqtt-topics)
- [Development](#development)
- [Versioning](#versioning)
- [Authors](#authors)
- [License](#license)

<!-- END doctoc -->

## Deployment
`LabKraken` needs
 * a MongoDB [replica set](https://www.mongodb.com/docs/manual/replication/) with a login for its configuration. A
   single node is enough.
 * an MQTT broker to publish to.

All settings are described in the [configuration](#configuration).

### Docker Compose
The example starts `LabKraken` with a database and a broker of its own. To use existing ones, remove the services
`mongodb` and `mosquitto` and change `CONFIG_DATABASE_HOST` and `MQTT_HOST`.

1. Create a directory with a `.env` file, that holds the id of the node, a UUID of your choice, and the password of the
   database:
   ```bash
   mkdir kraken && cd kraken
   echo "NODE_ID=$(cat /proc/sys/kernel/random/uuid)" > .env
   echo "DATABASE_PASSWORD=change-me" >> .env
   ```
2. Create the `docker-compose.yml` in it:
   ```yaml
   services:
     kraken:
       image: ghcr.io/patrickbaus/sensordaemon:latest
       restart: always
       depends_on:
         mongodb:
           condition: service_healthy
         mosquitto:
           condition: service_started
       environment:
         - CONFIG_DATABASE_HOST=mongodb://kraken:${DATABASE_PASSWORD}@mongodb:27017/?replicaSet=rs0
         - MQTT_HOST=mosquitto
         - NODE_ID=${NODE_ID}
         - NODE_LABEL=Lab 1

     # A single-node replica set with the login kraken. The key file is required by MongoDB for a replica set with a
     # login.
     mongodb:
       image: mongo:9.0
       restart: always
       entrypoint:
         - bash
         - -c
         - |
           [ -f /data/db/keyfile ] || openssl rand -base64 756 > /data/db/keyfile
           chmod 400 /data/db/keyfile && chown mongodb:mongodb /data/db/keyfile
           exec docker-entrypoint.sh mongod --replSet rs0 --keyFile /data/db/keyfile --bind_ip_all
       environment:
         - MONGO_INITDB_ROOT_USERNAME=kraken
         - MONGO_INITDB_ROOT_PASSWORD=${DATABASE_PASSWORD}
       ports:
         - "127.0.0.1:27017:27017"
       volumes:
         - mongodb:/data/db
       healthcheck:
         # Initiates the replica set on the first start
         test: >
           mongosh -u kraken -p "${DATABASE_PASSWORD}" --quiet --eval
           "try { rs.status() } catch (e) { rs.initiate({_id: 'rs0', members: [{_id: 0, host: 'mongodb:27017'}]}) }
           if (!db.hello().isWritablePrimary) quit(1)"
         interval: 5s
         start_period: 30s

     # A broker without a login and without encryption, therefore only published on the loopback interface
     mosquitto:
       image: eclipse-mosquitto:2
       restart: always
       command: mosquitto -c /mosquitto-no-auth.conf
       ports:
         - "127.0.0.1:1883:1883"

   volumes:
     mongodb:
   ```
3. Start it and check the log:
   ```bash
   docker compose up -d
   docker compose logs kraken
   ```
4. Check, that the node is online:
   ```bash
   docker compose exec mosquitto mosquitto_sub -t 'nodes/+/online' -v -C 1
   ```
5. Add the [hosts](#hosts) and [sensors](#sensors) to the database.

The password must not contain characters, that have a meaning in a URI, like `@`, `:`, `/` or `%`.

### Local
`LabKraken` needs Python 3.12 or later and [git](https://git-scm.com/). The example uses the database and the broker of
the [Docker Compose](#docker-compose) example, started with `docker compose up -d mongodb mosquitto`. For other ones,
change `CONFIG_DATABASE_HOST` and `MQTT_HOST`.

1. Get the code and install the dependencies:
   ```bash
   git clone https://github.com/PatrickBaus/sensorDaemon.git
   cd sensorDaemon
   python3 -m venv .venv
   . .venv/bin/activate
   python3 -m pip install --upgrade pip
   python3 -m pip install --require-hashes -r requirements.txt
   python3 -m pip install --no-deps --editable ./models
   ```
2. Write the version, which is taken from the git tag, to `_version.py`:
   ```bash
   python3 -m pip install --group version
   python3 -m setuptools_scm --force-write-version-files
   ```
3. Create the settings in `.env`:
   ```bash
   cat > .env << EOF
   CONFIG_DATABASE_HOST=mongodb://127.0.0.1:27017/?directConnection=true
   CONFIG_DATABASE_USER=kraken
   CONFIG_DATABASE_PASSWORD=change-me
   MQTT_HOST=127.0.0.1
   NODE_ID=$(python3 -c "import uuid; print(uuid.uuid4())")
   NODE_LABEL=Lab 1
   EOF
   ```
4. Start it:
   ```bash
   python3 kraken_ethernet.py
   ```
5. Add the [hosts](#hosts) and [sensors](#sensors) to the database.

`directConnection=true` is only needed for the database of the example, whose replica set member is known by its name
inside of Docker. Use `?replicaSet=<name>` otherwise.

## Configuration
### Settings
Every setting is read from its environment variable, or from a `.env` file in the working directory, if the variable is
not set. [`.env.example`](.env.example) lists all of them.

| Variable                   | Default         | Description                                                                         |
|----------------------------|-----------------|-------------------------------------------------------------------------------------|
| `CONFIG_DATABASE_HOST`     | required        | The [connection string](https://www.mongodb.com/docs/manual/reference/connection-string/) of the database, e.g. `mongodb://user:password@database-server:27017/?replicaSet=rs0` |
| `CONFIG_DATABASE_USER`     |                 | The login, if it is not part of `CONFIG_DATABASE_HOST`. The login in `CONFIG_DATABASE_HOST` is preferred. |
| `CONFIG_DATABASE_PASSWORD` |                 | See `CONFIG_DATABASE_USER`                                                          |
| `CONFIG_DATABASE_NAME`     | `sensor_config` | The name of the database                                                            |
| `MQTT_HOST`                | required        | One or more brokers, separated by commas: `host[:port]` (default port 1883) or, for an encrypted connection, `mqtts://host[:port]` (default port 8883) |
| `MQTT_CLIENT_USER`         |                 | The login of the broker, if it needs one                                            |
| `MQTT_CLIENT_PASSWORD`     |                 | See `MQTT_CLIENT_USER`                                                              |
| `MQTT_TLS_INSECURE`        | `false`         | For testing only: `true` does not check the certificate of a broker with `mqtts://`. Anyone on the network can then pose as the broker and read the password. |
| `NODE_ID`                  |                 | The id of the node, a UUID. Without it, the node serves all hosts and does not publish its [status](#mqtt-topics). |
| `NODE_LABEL`               | the hostname    | A human-readable label of the node                                                  |
| `NODE_HOSTNAME`            | the hostname    | The hostname of the machine running the node                                        |
| `NODE_ADDRESS`             | detected        | The IP address of the node                                                          |
| `NODE_STATUS_INTERVAL`     | `10`            | The time in seconds between two updates of the statistics of the node               |
| `LOG_LEVEL`                | `INFO`          | The level of the log: `DEBUG`, `INFO`, `WARNING`, `ERROR`, `CRITICAL` or a number   |

 * `LabKraken` does not start without a login of the database. All missing or invalid settings are reported at once,
   without their values.
 * Any setting can be read from a file, e.g. a Docker secret, whose path is given in the variable with the suffix
   `_FILE`, e.g. `MQTT_CLIENT_PASSWORD_FILE=/run/secrets/mqtt_password`. The file is preferred over the variable. If the
   file cannot be read or is empty, the variable is used. If that is not set either, `LabKraken` does not start.
 * An empty value means "not set".
 * With `mqtts://`, the certificate of the broker is checked. If your own certificate authority signed it, set the
   environment variable `SSL_CERT_FILE` to a file with the trusted certificates. It is not read from the `.env` file.
 * Inside a container, the hostname and the address are those of the container, which are of no use to clients. Set
   `NODE_HOSTNAME` to the name of the machine. Its address is then looked up and published. If the name cannot be
   resolved inside the container, set `NODE_ADDRESS` as well. Without either, the address is published as `null`.

### Hosts
A host is a device, that sensors are connected to, e.g. a Tinkerforge brick daemon, a GPIB controller or an Ethernet
instrument. The hosts are the documents of the collection `SensorHost` of the database. This adds a Tinkerforge host to
the database of the [Docker Compose](#docker-compose) example:

```bash
docker compose exec mongodb mongosh -u kraken -p change-me --authenticationDatabase admin --quiet sensor_config --eval '
  db.SensorHost.insertOne({
    _id: UUID(), label: "Lab 1 brick daemon", driver: "tinkerforge2", hostname: "192.0.2.10", port: 4223,
    node_id: null, reconnect_interval: null
  })'
```

| Field                  | Required  | Description                                                                                                  |
|------------------------|-----------|--------------------------------------------------------------------------------------------------------------|
| `_id`                  | yes       | The id of the host, a UUID                                                                                   |
| `label`                | yes       | A human-readable label of the host, or `null`                                                                |
| `description`          | no        | A description of the host                                                                                    |
| `driver`               | yes       | The driver of the host: `tinkerforge2`, `labnode`, `generic_ethernet2`, `prologix_gpib2` or `linux-gpib`     |
| `hostname`             | see below | The hostname or IP address of the host                                                                       |
| `port`                 | see below | The port of the host, `1` to `65535`                                                                         |
| `board`                | see below | The GPIB board of the computer: its index, e.g. `0`, or its name in the Linux-GPIB configuration             |
| `pad`                  | see below | The primary GPIB address, `0` to `30`                                                                        |
| `sad`                  | no        | The secondary GPIB address, `0x60` to `0x7E`. `0` (default) disables it. Only with a `pad`.                  |
| `node_id`              | no        | The `NODE_ID` of the node, that serves the host. `null` or left out: all nodes serve it.                     |
| `reconnect_interval`   | yes       | The time in seconds to wait, before connecting again after an error. `null` selects the default of `1`.      |
| `enumeration_interval` | no        | Tinkerforge hosts only. The time in seconds between two searches for bricks and bricklets, greater than `0`. `null` (default) selects the default of `5`. |
| `enabled`              | no        | The node does not connect to a disabled host. Default `true`.                                                |

The driver decides, which fields make up the address of a host. The other ones must be left out or `null`. Only one
enabled host may use an address.

| Driver                                         | Required fields           |
|------------------------------------------------|---------------------------|
| `tinkerforge2`, `labnode`, `generic_ethernet2` | `hostname`, `port`        |
| `prologix_gpib2`                               | `hostname`, `port`, `pad` |
| `linux-gpib`                                   | `board`, `pad`            |

### Sensors
The sensors are the documents of the collection `Sensor` of the database, one per sensor with one channel per reading.
Each channel has its own MQTT topic and unit. See [the models of the configuration database](docs/models.md) for their
fields and examples, and for the package other programs use to validate them.

### Migrations
`LabKraken` migrates the database to the schema of its version, when it starts.
[`migrate.py`](migrate.py) shows and changes the schema version by hand, e.g. before going back to an older version. In
the Docker container use `docker compose exec kraken python3 migrate.py ...`:

```bash
python3 migrate.py status                                # The migration of the database and the one of this version
python3 migrate.py forward                               # Apply the new migrations, like Kraken does at startup
python3 migrate.py forward --dry-run                     # Check the new and disabled migrations and log the issues
python3 migrate.py back 2026-01-01T120000Z_add_location  # Undo the migrations after this one
python3 migrate.py back initial                          # Undo all migrations
```

## MQTT topics
Each reading of a sensor is published to the topic of its channel as a JSON object. `uuid` is the id of the sensor
config and `sid` the number of the channel:
```json
{"timestamp": 1700000000.0, "uuid": "a4777632-3de5-4682-a0a7-3f86d879c74d", "sid": 0, "value": 21.53, "unit": "°C"}
```

A node with a `NODE_ID` also publishes its status below `nodes/<NODE_ID>/`: whether it is online, its load, its logs
and the hosts and devices it found. See [the MQTT topics](docs/mqtt.md) for all topics and their payloads.

## Development
Install the dependencies as for a [local](#local) deployment, then run the tests with
[pytest](https://docs.pytest.org/). The tests marked `mongodb` need a MongoDB replica set, which
[`scripts/start-test-mongodb.sh`](scripts/start-test-mongodb.sh) starts with Docker. Without one they are skipped, and
the coverage is below the 100 % that `pytest --cov` requires.

```bash
python3 -m pip install --group test
export KRAKEN_TEST_MONGODB_URI="$(scripts/start-test-mongodb.sh)"
pytest --cov
docker rm -f kraken-test-mongodb
```

 * Any other replica set works as well, e.g. `KRAKEN_TEST_MONGODB_URI="mongodb://127.0.0.1:27017/?replicaSet=rs0"`.
   Each test uses a database of its own, that is dropped afterwards. `pytest -m "not mongodb"` leaves these tests out.
 * After changing the dependencies in `pyproject.toml`, regenerate the hash-pinned `requirements.txt` with
   `python3 -m pip install --group lock && scripts/update-requirements.sh`.
 * To write a migration of the database, copy [`migrations/_template.py`](migrations/_template.py), see the comments
   there.
 * The docstrings use the [Numpydoc](https://numpydoc.readthedocs.io/en/latest/format.html) style.

## Versioning
I use [SemVer](http://semver.org/) for versioning. For the versions available, see the [tags](../../tags) available for this repository.

The version is taken from the git tag by [setuptools-scm](https://setuptools-scm.readthedocs.io/). To release a new
version, push a new tag, e.g. `4.7.0`.

## Authors
* **Patrick Baus** - *Initial work* - [PatrickBaus](https://github.com/PatrickBaus)

## License
This project is licensed under the GPL v3 license - see the [LICENSE](LICENSE) file for details.
