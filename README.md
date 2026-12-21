[![GitHub release](https://img.shields.io/github/release/PatrickBaus/sensorDaemon.svg)](https://github.com/PatrickBaus/sensorDaemon/releases/latest)
[![CI](https://github.com/PatrickBaus/sensorDaemon/actions/workflows/ci.yml/badge.svg)](https://github.com/PatrickBaus/sensorDaemon/actions/workflows/ci.yml)
[![Update Python](https://github.com/PatrickBaus/sensorDaemon/actions/workflows/update-python.yml/badge.svg)](https://github.com/PatrickBaus/sensorDaemon/actions/workflows/update-python.yml)
[![Coverage](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/PatrickBaus/sensorDaemon/python-coverage-comment-action-data/endpoint.json)](https://github.com/PatrickBaus/sensorDaemon/tree/python-coverage-comment-action-data)
[![code style](https://img.shields.io/badge/code%20style-black-000000.svg)](https://github.com/psf/black)
[![License: GPL v3](https://img.shields.io/badge/License-GPL%20v3-blue.svg)](LICENSE)
[![Docker](https://img.shields.io/badge/docker-%230db7ed.svg?style=flat&logo=docker&logoColor=white)](https://github.com/PatrickBaus/sensorDaemon/pkgs/container/sensordaemon)
# LabKraken Sensor Daemon
`LabKraken` is a logging daemon for lab applications. It can extract data from a number of sources commonly found in
laboratories like:
 * [Tinkerforge](https://www.tinkerforge.com/en/shop/bricklets.html) sensors
 * [Labnodes](https://github.com/TU-Darmstadt-APQ/Labnode_PID)
 * SCPI-enabled devices via GPIB or Ethernet

The data is extracted from the devices and published via [MQTT](https://en.wikipedia.org/wiki/MQTT) for further
processing. Used with a datalogger like the [Kraken Logger](https://github.com/PatrickBaus/database_logger) and
a data visualisation frontend like [Grafana](https://grafana.com/grafana/) it allows precise monitoring of labs and
experiments in real time.

`LabKraken` is written in Python using the [asyncio](https://docs.python.org/3/library/asyncio.html) framework and runs on
both large scale servers and small [Raspberry Pis](https://www.raspberrypi.com/).

<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->

## Contents

- [Setup](#setup)
- [... via `docker-compose`](#-via-docker-compose)
- [Node status](#node-status)
- [Host configs](#host-configs)
- [Dependencies](#dependencies)
- [Models of the configuration database](#models-of-the-configuration-database)
- [Migrations of the configuration database](#migrations-of-the-configuration-database)
- [Tests](#tests)
- [Versioning](#versioning)
- [Documentation](#documentation)
- [Authors](#authors)
- [License](#license)

<!-- END doctoc -->

## Setup
`LabKraken` is best installed via the Docker image provided with this repository.

## ... via [`docker-compose`](https://github.com/docker/compose)

Basic example `docker-compose.yml` for the `LabKraken`:
```yaml
services:
  kraken:
    image: ghcr.io/patrickbaus/sensordaemon:latest
    container_name: kraken
    restart: always
    environment:
      - CONFIG_DATABASE_HOST=mongodb://foo:bar@database-server:27017
      - MQTT_HOST=mqtt-broker
      - NODE_ID=a4777632-3de5-4682-a0a7-3f86d879c74d
      - NODE_LABEL=Lab 1
```

The configuration database needs a login: either in `CONFIG_DATABASE_HOST` as above, or with `CONFIG_DATABASE_USER` and
`CONFIG_DATABASE_PASSWORD`, which can also be read from Docker secret files (`CONFIG_DATABASE_USER_FILE`,
`CONFIG_DATABASE_PASSWORD_FILE`). Kraken does not start without a login or with an invalid `CONFIG_DATABASE_HOST`. If both
are given, the login in `CONFIG_DATABASE_HOST` is used. `CONFIG_DATABASE_NAME` selects the database (default
`sensor_config`).

`LOG_LEVEL` sets the level of the log, a name like `DEBUG` or a number (default `INFO`).

Every setting is read from its environment variable, or from a `.env` file in the working directory, if the variable is
not set. [`.env.example`](.env.example) lists all of them with their defaults; copy it with `cp .env.example .env` and
uncomment what you need. `.env` is ignored by git and not copied into the Docker image. Any setting can also be read from a Docker secret file, whose path is given in the variable with the suffix
`_FILE`, e.g. `MQTT_CLIENT_PASSWORD_FILE=/run/secrets/mqtt_password`. The file is preferred over the variable. A file,
that cannot be read, is ignored with a warning. An empty value means "not set". Kraken checks all settings, when it
starts, and reports all missing or invalid ones at once, without their values.

## Node status
Each node with a `NODE_ID` publishes its status to two retained MQTT topics. Clients, like a web interface, can use them
to show a human-readable name instead of the node id and to see, which nodes are online.

`nodes/<NODE_ID>/info` describes the node:
```json
{"label": "Lab 1", "hostname": "lab1-pi", "address": "192.168.1.23", "version": "5.1.0", "started": 1700000000.0}
```
`label` is the human-readable label of the node, set by `NODE_LABEL`. `started` is the Unix timestamp of the start of the
node.

`nodes/<NODE_ID>/online` is `true` or `false`. The node publishes `true` when it connects to the broker and `false` when
it shuts down. If the node loses its connection to the broker, the broker publishes `false` as the last will of the
node.

A client asks all nodes to publish their info, their online state, their [hosts and devices](#hosts-and-devices) and
their [logs](#logs) again by publishing any message to `nodes/announce`, e.g. `mosquitto_pub -t nodes/announce -n`. A
client subscribed to `nodes/#` should do this after subscribing, because some brokers, e.g. RabbitMQ, do not deliver
retained messages to subscriptions with wildcards. It would not learn about the nodes, that are already running,
otherwise. A node answers the first request at once. Further requests within 5 seconds are answered once, at the end of
these 5 seconds.

| Variable               | Default                       | Description                                                                        |
|------------------------|-------------------------------|------------------------------------------------------------------------------------|
| `NODE_LABEL`           | the hostname                  | A human-readable label of the node, published as `label`                           |
| `NODE_HOSTNAME`        | the hostname of the container | The hostname of the machine running the node                                       |
| `NODE_ADDRESS`         | detected                      | The IP address of the node                                                         |
| `NODE_STATUS_INTERVAL` | `10`                          | The time in seconds between two updates of the details of the node                 |

If `NODE_ADDRESS` is not set, the address of `NODE_HOSTNAME` is published, if that is set. Otherwise, the local address
used to reach the broker is published. Loopback addresses are skipped.

Inside a container, the hostname is the id of the container and the local address is the address of the container,
which is of no use to clients. Set `NODE_HOSTNAME` to the name of the machine. Its address is then looked up and
published. If the name cannot be resolved inside the container, set `NODE_ADDRESS` as well. Without either, the address
is published as `null`, because the address of the container is never published:
```yaml
services:
  kraken:
    environment:
      - NODE_HOSTNAME=lab1-pi
```

### Details
Details, that change while the node is running, are published periodically to their own topics `nodes/<NODE_ID>/<name>`.
Statistics, like the load, are published below `nodes/<NODE_ID>/statistics/`.
They are updated every `NODE_STATUS_INTERVAL` seconds (default `10`). They are not retained, because they are of no
interest while the node is down. A client receives them within one interval after subscribing.

### Load
The load of the node is published to `nodes/<NODE_ID>/statistics/load`:
```json
{
  "average": [0.52, 0.31, 0.2],
  "cpus": 4,
  "process_cpu": 3.5,
  "process_memory": 52428800,
  "memory_total": 3977527296,
  "memory_available": 3111387136
}
```
`average` is the system load average over the last 1, 5 and 15 minutes and `cpus` the number of CPUs. `process_cpu` is
the CPU time used by Kraken since the last status update in percent of one CPU. `process_memory` is the resident memory
of Kraken, `memory_total` and `memory_available` are the memory of the machine, all in bytes. Values that are not
available on the platform are `null`. Inside a container, the load average and the memory are those of the host.

### Sensors
The number of sensors the node is connected to is published to `nodes/<NODE_ID>/statistics/sensors`:
```json
{"connected": 12, "disabled": 1, "unconfigured": 2, "unconnected": 1}
```
`connected` counts the sensors, that stream data, `disabled` the sensors, whose configuration is disabled, and
`unconfigured` the sensors found without a valid configuration, e.g. a Tinkerforge bricklet that is not in the
database. `unconnected` counts the enabled hosts served by this node, whose transport is not connected, e.g. because the
host is unreachable. The hosts and the sensors themselves are published as [hosts and devices](#hosts-and-devices).

### Datagrams
Statistics of the data sent to the broker are published to `nodes/<NODE_ID>/statistics/datagrams`:
```json
{"rate": 12.5, "received": 104523, "published": 104520, "dropped": 0, "queued": 3}
```
`rate` is the number of datagrams published per second since the last status update. `received` counts the
datagrams received from the sensors, `published` those sent to the broker and `dropped` those that could not be sent,
e.g. because they could not be serialized, all since the start of the node. `queued` is the number of datagrams
waiting to be sent. It grows while the broker is unreachable.

### Logs
The last 5 log entries of each log level are published as a retained JSON list to `nodes/<NODE_ID>/logs/<level>`, the
oldest entry first. `<level>` is `critical`, `error`, `warning`, `info` or `debug`. Every level, that the node logs, is
published, so `LOG_LEVEL` (default `INFO`) decides, whether the `info` and `debug` lists are filled.
Subscribe to `nodes/<NODE_ID>/logs/#` to get all of them. Each entry names its level, e.g. in
`nodes/<NODE_ID>/logs/error`:
```json
[
  {
    "timestamp": 1700000000.0,
    "level": "ERROR",
    "logger": "managers",
    "message": "Unexpected error while streaming data from Lab DMM. Restarting the transport.",
    "exception": "Traceback (most recent call last): ..."
  }
]
```
`exception` is `null` if there is none. Long messages and tracebacks are shortened. The debug messages of the MQTT
client are never published, because it logs every message it sends. The lists survive a restart of the node, because the
node reads them back from the broker when it starts. To clear a list, stop the node, delete the retained message, e.g.
using `mosquitto_pub -t nodes/<NODE_ID>/logs/error -r -n`, then start the node again. Like the status, the lists are
published again, when a client asks for it via `nodes/announce`.

### Hosts and devices
Each node with a `NODE_ID` publishes the hosts it serves and the devices its hosts found as retained messages below
`nodes/<NODE_ID>/hosts/<host_uuid>/`. A node without a `NODE_ID` does not publish them. `<host_uuid>` is the id of the
host config in the database. Each host and each device has two topics: `info` describes it and `online` is `true` or
`false`.

#### Hosts
A node serves the hosts assigned to it and the hosts not assigned to any node.

`nodes/<NODE_ID>/hosts/<host_uuid>/info` describes the host:
```json
{"label": "Lab", "driver": "tinkerforge2", "address": "192.168.1.50:4223", "enabled": true, "started": 1700000002.1, "node_started": 1700000000.0}
```
* `driver` is the driver of the host and `label` the label of the host config.
* `address` is the address of the host as the transport uses it: `hostname:port` for Ethernet hosts and the board name
  of a Linux-GPIB controller.
* `enabled` is the enabled flag of the host config. A disabled host, that is assigned to the node, is published with
  `"enabled": false`. It is never online.
* `started` is the Unix timestamp, when the node started to serve the host. It does not change, when the host connects
  or disconnects, only the `online` topic does. It is only reset, when the host is released and served again. This
  happens whenever its host config changes, e.g. its label, see below.

`nodes/<NODE_ID>/hosts/<host_uuid>/online` is `true` while the transport of the node is connected to the host, e.g.
while the TCP connection to a brick daemon or an Ethernet instrument is open, and `false` otherwise. It does not tell,
whether the host has any devices. These are published below the host.

Both are published, when the node starts to serve the host. `online` is updated, when the host connects or
disconnects. When its config changes, e.g. when it is disabled or its label or address are changed, the transport of
the host is replaced: the host is released and served again, so its messages and the messages of its devices are
deleted and published again with a new `started`. Both messages are deleted by publishing empty retained messages, when
the node stops serving the host: when the host config is deleted or assigned to another node. The messages of its
devices are deleted with them.

#### Devices
`nodes/<NODE_ID>/hosts/<host_uuid>/devices/<device_uuid>/info` describes a device found by the host:
```json
{"label": "Lab humidity", "driver": "Humidity Bricklet 2.0", "enabled": true, "uid": 123456, "device_type": 283, "configured": true, "started": 1700000005.2, "node_started": 1700000000.0}
```
* `<device_uuid>` is the id of the sensor config of the device. The uid is not used to identify a device, because it
  can be changed in the device. A Tinkerforge device without a sensor config is published by a name-based uuid
  (version 5) of its uid instead: `uuid5(UNCONFIGURED_DEVICE_NAMESPACE, "tinkerforge:<uid>")`, see
  `device_presence.py`. It is the same on every node and after every restart.
  * Generic sensors (Ethernet and GPIB) are found, when their host is connected and they have a sensor config.
  * Tinkerforge bricklets and APQ LabNodes are not linked to a host in the database. A node finds them on every host of
    their driver. A LabNode uses its own uuid as the id of its sensor config. It is published, as soon as it is found,
    even without a sensor config. A Tinkerforge brick or bricklet is published by the id of its sensor config, which is
    found by its uid. Without a sensor config, it is published by the uuid derived from its uid. When a sensor config is
    created for it, the device moves to the id of the config: its messages below the derived uuid are deleted. When its
    sensor config is removed, it moves back.
  * The sensor config of a Tinkerforge bricklet is found by its uid, so a node serves each uid only once. If several
    hosts of a node have a brick or bricklet with the same uid, e.g. because a uid was changed, the device found first
    is served. The others are not served or published, and a warning naming the uid and the hosts is logged once. When
    the served device is gone, e.g. because it was unplugged or its host disconnected, a waiting device of another host
    is served instead. The device then moves to that host: its messages below the old host are deleted, see below.
* `driver` is the human-readable type of the device, not the driver of its host:
  * Tinkerforge bricks and bricklets: the display name of the device in tinkerforge-async, e.g.
    `Humidity Bricklet 2.0`, `Temperature Bricklet 2.0` or `Master Brick`.
  * APQ LabNodes: the device name of labnode-async, e.g. `PID Controller`.
  * Generic SCPI sensors (`generic_scpi2`): the full reply of the instrument to `*IDN?`, its manufacturer, model,
    serial number and revision, e.g. `HEWLETT-PACKARD,34401A,0,11-5-2`. The device is published with `generic_scpi2`
    first. Once the reply was read after connecting, the info is published again with it. After a reconnect, the
    device is published with the reply read last right away, and only published again, if the reply changed. If the
    reply cannot be read or is empty, the driver name, or the reply read on an earlier connection, is kept.
  * Other generic sensors, that do not support `*IDN?`, e.g. the HP 3478A (`hp3478a2`): the sensor driver of their
    sensor config.
* `label` and `enabled` are the label and the enabled flag of the sensor config. A device with a disabled config is
  published, but does not stream data. A device without a sensor config is published with `"label": null` and
  `"enabled": false`. The info is updated, when the label or the enabled flag change.
* `uid` is the uid of a Tinkerforge brick or bricklet, the uid its sensor config refers to, or the serial number of a
  LabNode. It is `null` for generic sensors, which are configured per host.
* `device_type` is the numeric type of the device, an integer or `null`. Unlike `driver`, it is stable and can be used
  to look up the device in its library, e.g. the names of the functions and callbacks behind its sids:
  * Tinkerforge bricks and bricklets: the `DEVICE_IDENTIFIER` of the device class in tinkerforge-async, e.g. `283` for
    a Humidity Bricklet 2.0 or `2113` for a Temperature Bricklet 2.0.
  * APQ LabNodes: the `DeviceIdentifier` of labnode-async, e.g. `0` for a PID Controller.
  * Generic sensors: `null`.
* `configured` is `false` for a device without a sensor config, i.e. a Tinkerforge device or a LabNode, that was found,
  but is not configured yet. It does not stream data. Otherwise, it is `true`.
* `started` is the Unix timestamp, when the device was found. It does not change, when the device is enumerated
  again or its config changes, but when it is found again after it was offline.

`nodes/<NODE_ID>/hosts/<host_uuid>/devices/<device_uuid>/online` is `true` while the host sees the device and `false`,
after the device was lost ungracefully. The info of an offline device is kept, so that it can still be seen.

A device that goes away gracefully, i.e. cleanly and on purpose, is deleted: both of its messages are deleted by
publishing empty retained messages. A device that is lost because of an error only goes offline:

| Event | Device |
|-------|--------|
| Its sensor config is removed. A Tinkerforge sensor config, that is changed in the database, is removed and added again, so its messages are deleted and published again. | deleted |
| The same device is found by another host of this node, e.g. a bricklet, that was moved to another brick daemon, or a device with the same uid, that takes over. | deleted on the old host |
| A Tinkerforge brick daemon reports the brick or bricklet as disconnected, e.g. because it was unplugged. | deleted |
| The connection to a Tinkerforge or generic (Ethernet, GPIB) host is closed without an error. This happens when the node closes it itself, e.g. because the host config changed or was removed, or the transport was cancelled. | all devices of the host deleted |
| The host is no longer served by this node, see above. | all devices of the host deleted |
| The connection to the host fails, e.g. a timeout, a connection reset or a host that closed the connection. | offline |
| A sensor stops because of an error, e.g. a timeout of the device or invalid data. | offline |
| A Tinkerforge bricklet is reset and enumerated again. Its sensor is replaced by a new one. | offline, then online again |
| A Tinkerforge bricklet is reset without being enumerated again, or it rejects requests, e.g. in bootloader mode while it is flashed. Its sensor configures it again, when it is back. | unchanged |
| The connection to an APQ LabNode is closed for whatever reason. Its transport cannot tell a clean close from an error. | offline |

A device, that moved to a host of another node, is deleted on the old node, if the old host reported it as
disconnected, e.g. an unplugged bricklet. Otherwise, e.g. if the old host was switched off, it stays offline on the old
node, until the old node stops serving that host or is restarted.

#### Stale messages
`node_started` is the start of the node, see `started` in `nodes/<NODE_ID>/info`. A node that crashed or lost its
connection to the broker cannot delete its hosts and devices. A shut-down node does not wait for them to be deleted
either. A host or device is only current, while the node is online and its `node_started` equals the `started` of the
node info. A client should ignore the `online` state of a host or device, whose info is not current.

All hosts and devices are published again, when the node reconnects to the broker, and when a client asks for them via
`nodes/announce`, see [Node status](#node-status).

## Host configs
The hosts are stored in the collection `SensorHost` of the database. A node serves the hosts assigned to it by
`node_id` and the hosts not assigned to any node. When a host config changes, the transport of the host is replaced, so
a change takes effect at once.

| Field                  | Required | Description                                                                                                  |
|------------------------|----------|--------------------------------------------------------------------------------------------------------------|
| `hostname`             | yes      | The hostname or IP address of the host, or the board name of a Linux-GPIB controller                         |
| `port`                 | yes      | The port of the host, `1` to `65535`                                                                         |
| `driver`               | yes      | The driver of the host: `tinkerforge2`, `labnode`, `generic_ethernet2`, `prologix_gpib2` or `linux-gpib`     |
| `pad`                  | yes      | The primary GPIB address, `0` to `30`, or `null`                                                             |
| `sad`                  | no       | The secondary GPIB address, `0x60` to `0x7E`. `0` or `null` (default) disables it.                           |
| `node_id`              | no       | The id of the node, that serves the host                                                                     |
| `reconnect_interval`   | yes      | The time in seconds to wait, before connecting again after an error. `null` selects the default of `1`.      |
| `enumeration_interval` | no       | Tinkerforge hosts only, see below. The time in seconds between two enumerations, greater than `0`. `null` (default) selects the default of `5`. |
| `enabled`              | no       | A disabled host is not served. Default `true`.                                                               |
| `label`                | yes      | A human-readable label of the host, or `null`                                                                |
| `description`          | no       | A description of the host                                                                                    |

### `enumeration_interval`
A Tinkerforge host is asked for its bricks and bricklets every `enumeration_interval` seconds. A bricklet, that has
started, does not always announce itself, e.g. when its firmware was updated and it leaves its bootloader. It is found
by the next enumeration instead, so this is the longest time it takes, until such a bricklet sends data again. A host
config without the field uses the default. The other drivers ignore the field.

A bricklet, that was only reset, cannot be found this way, because it answers the same before and after a reset. Its
sensor reads one of its callback configurations back once a second instead and configures the bricklet again, when the
configuration is gone. This includes its `on_connect` functions and is independent of this interval. A bricklet
without a sensor, that sends data, has nothing to read back, so its `on_connect` functions are not called again after
a reset.

## Dependencies
Version ranges are declared in `pyproject.toml`. The Docker image and the CI install the exact, hash-checked versions
listed in `requirements.txt`, so a build cannot pick up a package file that was not reviewed.

`requirements.txt` is kept up to date automatically: the "Update requirements" workflow regenerates the file with the
newest versions `pyproject.toml` allows and opens a pull request when something changed. It runs whenever
`pyproject.toml` changes on the default branch (for example after a Dependabot pull request was merged), once a day
for new releases within the existing ranges, and on demand from the Actions tab.

After changing the dependencies in `pyproject.toml` yourself, regenerate the file in the same pull request with
[uv](https://docs.astral.sh/uv/):

```bash
python -m pip install --group lock
scripts/update-requirements.sh
```

## Models of the configuration database
The models of the configuration database (the hosts and the sensors) are a small package of their own in
[`models/`](models), `kraken-config-models`. It only depends on [pydantic](https://docs.pydantic.dev/), not on
pymongo, so other programs, e.g. a web interface that edits the configs, can validate the documents with the
same models as the daemon. Install it alone from a release tag of this repository, that contains `models/`:

```bash
python3 -m pip install "kraken-config-models @ git+https://github.com/PatrickBaus/sensorDaemon@<tag>#subdirectory=models"
```

Without git, or to pin the package with a hash (`--require-hashes`), install it from the release tarball instead. The
tarball has the version of its tag, see `.git_archival.txt`:

```bash
python3 -m pip install "kraken-config-models @ https://github.com/PatrickBaus/sensorDaemon/archive/refs/tags/<tag>.tar.gz#subdirectory=models"
```

```python
from kraken_config_models import COLLECTIONS

for collection in COLLECTIONS:
    print(collection.name, collection.unique_fields, collection.unique_filter)
```

`COLLECTIONS` lists the MongoDB collections, the model of their documents and the fields of their unique index. If
`unique_filter` is set, the index only applies to the matching documents: only one enabled host may use a hostname and
port. If existing configs violate a unique index, the daemon logs them and runs without the indexes until they are
fixed. An index on the unique fields with other options, e.g. the unique index on (hostname, port) of all hosts that
older versions created, is replaced. If the indexes cannot be created for another reason, the daemon logs it and serves
the configs without them. The package has the version of the daemon release it was taken from. The daemon uses it as the base of its
documents in `database/models.py`, which it reads with the asyncio client of [pymongo](https://pymongo.readthedocs.io/).
The Docker image installs it, when running Kraken from a git checkout, install it next to the other dependencies:

```bash
python3 -m pip install --require-hashes -r requirements.txt
python3 -m pip install --no-deps --editable ./models
```

### The shared sensor collection
The package also has the models of the shared collection `Sensor` (`SENSOR`), that will replace the collections of the
Tinkerforge, LabNode and generic sensors, once a migration moves the configs there. Until then, the daemon does not
use it. Each sensor has a `type` and a list of `channels`, one per reading (`sid`), each with its own topic and unit.
`SENSOR_ADAPTER` validates a document of any type and returns the model of its type. The topics of the enabled sensors
are unique across all sensors, which MongoDB enforces with a unique index.

The sensor models are generic in the type of their channels, so that another program can store more settings per
channel in the same document. `SensorOf` is the union of the sensor types for its channel types:

```python
from kraken_config_models import Channel, LabnodeChannel, SensorOf, TinkerforgeChannel
from pydantic import TypeAdapter


class StoredChannel(Channel):
    retention_days: int = 30


class StoredTinkerforgeChannel(TinkerforgeChannel, StoredChannel): ...


class StoredLabnodeChannel(LabnodeChannel, StoredChannel): ...


StoredSensor = SensorOf[StoredTinkerforgeChannel, StoredLabnodeChannel, StoredChannel]
STORED_SENSOR_ADAPTER: TypeAdapter[StoredSensor] = TypeAdapter(StoredSensor)
```

The daemon ignores the fields it does not know. Store the documents with `model_dump(by_alias=True)`, which writes the
id as `_id`, and change them with `$set`, not by replacing them, so that the fields of the other programs survive.

## Migrations of the configuration database
Kraken owns the schema of the configuration database. When the schema changes, the documents are converted by a
migration in [`migrations/`](migrations).

### How the migrations are applied
Kraken applies the new migrations, when it connects to the database, before it creates the indexes and serves any
config. The migrations are applied in the order of their names. Each one runs in a transaction of its own, which needs
the replica set, that Kraken needs for the change streams anyway. The collection `migrations_log` records each migration
in the same transaction, so a migration is either applied and recorded, or neither. The last one is marked as the
current one.

* Only one instance of Kraken migrates the database at a time. It holds a lock in the collection `migrations_lock`.
  Other instances, that start at the same time, wait and then find the database up to date. The lock expires two
  minutes after it was taken or renewed before a migration, so the lock of an instance, that crashed, does not block
  the others.
* If a migration fails, its transaction is aborted and the error is logged. The migrations before it stay applied.
  Kraken does not serve the configs from a database, that is not migrated, and tries again every 5 s, e.g. after a
  connection loss.
* If the database was migrated by a newer version of Kraken, i.e. `migrations_log` names a migration unknown to this
  version, Kraken refuses to use it, instead of applying the migrations again.
* While Kraken is running, it watches `migrations_log`. If another instance migrates the database to a schema other
  than the one of this version, e.g. a newer version of Kraken on another node, this instance logs the reason and stops
  with exit code 1, including its sensors, because it cannot read the configs of the new schema. After a restart, it
  refuses the database, see above, until it is updated. Instances older than this check do not stop. Update them
  first.
* Update the programs, that edit the configs, e.g. the web interface, together with Kraken.

### Writing a migration
Copy the template to a module named after the current time in ISO 8601 (UTC), e.g. `2026-01-01T120000Z`, and the
change. Modules starting with an underscore are skipped.

```bash
cp migrations/_template.py "migrations/$(date -u +%Y-%m-%dT%H%M%SZ)_add_location.py"
```

A migration defines two coroutine functions, that get the database (a pymongo `AsyncDatabase`) and the session of
the transaction:
`forward()` migrates the database to the new schema, `backward()` back to the previous one. Pass the `session` to each
query, so that it is part of the transaction.

A migration must not import the models of Kraken (`database.models`, `kraken_config_models`), because they change with
the schema, while a migration must convert the documents of the schema it was written for, forever. It works on the
documents as they are stored, e.g. with `update_many()`, or by reading and writing each document. Kraken creates the
indexes from its models after migrating, so a migration does not create them.

```python
async def forward(database, session):
    await database.SensorHost.update_many(
        {"location": {"$exists": False}}, {"$set": {"location": "lab"}}, session=session
    )


async def backward(database, session):
    await database.SensorHost.update_many({}, {"$unset": {"location": ""}}, session=session)
```

Some commands cannot run in a transaction, e.g. dropping a collection. Put them in the optional coroutine functions
`after_forward(database)` and `after_backward(database)`, which run after the commit. They must be safe to run again:
`after_forward()` of the current migration runs again, each time Kraken connects, in case it crashed before it was done.
E.g. a migration, that replaces a collection, copies the documents in `forward()` and drops the old collection in
`after_forward()`.

Keep each migration short: MongoDB aborts a transaction after 60 s by default. The tests in
[`tests/test_migrations.py`](tests/test_migrations.py) run the migrations in [`tests/migrations`](tests/migrations) on an
in-memory database. Test a new migration the same way. The tests in [`tests/test_mongodb.py`](tests/test_mongodb.py) run
them in real transactions, see [Tests](#tests).

### Migrating by hand
[`migrate.py`](migrate.py) shows the schema version of the database, and migrates it back, e.g. before going back to an
older version of Kraken. It reads the `CONFIG_DATABASE_*` settings like Kraken and takes the same lock. Run it in the
working directory of the Docker image (`docker exec -it <container> python3 migrate.py ...`) or of the repository:

```bash
python3 migrate.py status                                # The migration of the database and the one of this version
python3 migrate.py back 2026-01-01T120000Z_add_location  # Undo the migrations after this one
python3 migrate.py back initial                          # Undo all migrations
python3 migrate.py forward                               # Apply the new migrations, like Kraken does, when it connects
python3 migrate.py forward --dry-run                     # Check the new migrations, without changing anything
python3 migrate.py back initial --dry-run                # Check the rollback, without changing anything
```

A running instance of Kraken stops, when the database is migrated back, and a newer version applies the migrations
again, when it connects. So stop the newer instances first.

#### Dry run
`--dry-run` checks the migrations before they are applied, e.g. against the production database before updating Kraken.
It runs all migrations, that would be applied or undone, in a single transaction, that is aborted at the end, so the
database is not changed. Each migration sees the changes of the ones before it. The issues, that a migration finds,
e.g. configs that conflict with a new unique index, are logged, and the script exits with code 1. A dry run neither
takes the migration lock nor writes the migration log. The steps after the transaction (`after_forward()`,
`after_backward()`, e.g. dropping a collection) are not run, because they cannot be undone; the dry run logs, which
migrations have such steps. MongoDB aborts a transaction after 60 s by default, which limits the size of a dry run.

## Tests
Set up the dependencies like the [CI/CD pipeline](.github/workflows/ci.yml) does and run the tests with
[pytest](https://docs.pytest.org/):

```bash
python3 -m pip install --require-hashes -r requirements.txt
python3 -m pip install --no-deps --editable ./models
python3 -m pip install --group test --group version
python3 -m setuptools_scm --force-write-version-files
export KRAKEN_TEST_MONGODB_URI="$(scripts/start-test-mongodb.sh)"
pytest --cov
docker rm -f kraken-test-mongodb
```

The tests of the configuration database, marked `mongodb`, e.g. of the queries, transactions, indexes and change
streams, need a MongoDB replica set at `KRAKEN_TEST_MONGODB_URI`. Without one they are skipped, and the coverage is
below the 100 % that `pytest --cov` requires. With [Docker](https://www.docker.com/),
[`scripts/start-test-mongodb.sh`](scripts/start-test-mongodb.sh) builds [`tests/mongodb/Dockerfile`](tests/mongodb/Dockerfile),
starts it as a single-node replica set and prints its URI, see above. The CI uses the same script, and Dependabot keeps
the image of the Dockerfile up to date.

Any other replica set works as well, e.g. `KRAKEN_TEST_MONGODB_URI="mongodb://127.0.0.1:27017/?replicaSet=rs0"`.
Each test gets a database of its own with a unique name, that is dropped afterwards. The CI sets
`KRAKEN_TEST_MONGODB_REQUIRED=1`, so that these tests fail instead of being skipped, if the database is missing.
`pytest -m "not mongodb"` leaves them out.

## Versioning
I use [SemVer](http://semver.org/) for versioning. For the versions available, see the [tags](../../tags) available for this repository.

The version is not stored in the source code. It is taken from the git tag by
[setuptools-scm](https://setuptools-scm.readthedocs.io/). To release a new version, push a new tag, e.g. `4.7.0`. The
Docker image built from it reports version 4.7.0. Commits after a tag get a development version like `4.7.1.dev3`.

When running Kraken from a git checkout, write `_version.py` first:
```bash
python3 -m pip install --group version
python3 -m setuptools_scm --force-write-version-files
```

## Documentation
I use the [Numpydoc](https://numpydoc.readthedocs.io/en/latest/format.html) style for documentation.

## Authors
* **Patrick Baus** - *Initial work* - [PatrickBaus](https://github.com/PatrickBaus)

## License
This project is licensed under the GPL v3 license - see the [LICENSE](LICENSE) file for details.
