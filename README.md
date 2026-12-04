[![GitHub release](https://img.shields.io/github/release/PatrickBaus/sensorDaemon.svg)](../../releases/latest)
[![CI workflow](https://img.shields.io/github/actions/workflow/status/PatrickBaus/sensorDaemon/ci.yml?branch=master&label=ci&logo=github)](../../actions?workflow=ci)
[![Coverage](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/PatrickBaus/sensorDaemon/python-coverage-comment-action-data/endpoint.json)](https://github.com/PatrickBaus/sensorDaemon/tree/python-coverage-comment-action-data)
[![code style](https://img.shields.io/badge/code%20style-black-000000.svg)](https://github.com/psf/black)
[![License: GPL v3](https://img.shields.io/badge/License-GPL%20v3-blue.svg)](LICENSE)
[![Docker](https://img.shields.io/badge/docker-%230db7ed.svg?style=flat&logo=docker&logoColor=white)](../../pkgs/container/sensordaemon)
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

# Setup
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
      - SENSORS_DATABASE_HOST=mongodb://foo:bar@database-server:27017
      - MQTT_HOST=mqtt-broker
      - NODE_ID=a4777632-3de5-4682-a0a7-3f86d879c74d
      - NODE_NAME=Lab 1
```

## Node status
Each node with a `NODE_ID` publishes its status to two retained MQTT topics. Clients, like a web interface, can use them
to show a human-readable name instead of the node id and to see, which nodes are online.

`nodes/<NODE_ID>/info` describes the node:
```json
{"name": "Lab 1", "hostname": "lab1-pi", "address": "192.168.1.23", "version": "5.1.0", "started": 1700000000.0}
```
`started` is the Unix timestamp of the start of the node.

`nodes/<NODE_ID>/online` is `true` or `false`. The node publishes `true` when it connects to the broker and `false` when
it shuts down. If the node loses its connection to the broker, the broker publishes `false` as the last will of the
node.

A client asks all nodes to publish their info, their online state, their [discovered devices](#discovered-devices) and
their [logs](#logs) again by publishing any message to `nodes/announce`, e.g. `mosquitto_pub -t nodes/announce -n`. A
client subscribed to `nodes/#` should do this after subscribing, because some brokers, e.g. RabbitMQ, do not deliver
retained messages to subscriptions with wildcards. It would not learn about the nodes, that are already running,
otherwise. A node answers the first request at once. Further requests within 5 seconds are answered once, at the end of
these 5 seconds.

| Variable               | Default                       | Description                                                                        |
|------------------------|-------------------------------|------------------------------------------------------------------------------------|
| `NODE_NAME`            | the hostname                  | A human-readable name of the node                                                  |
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
The sensors the node is connected to are published to `nodes/<NODE_ID>/statistics/sensors`:
```json
{
  "connected": 12,
  "disabled": 1,
  "unconfigured": 2,
  "unconnected": 1,
  "connected_sensors": [
    {
      "uuid": "6ab0f6c4-7c55-4c8e-9a56-46e1a8a5e1d1",
      "label": "Lab temperature",
      "driver": "tinkerforge",
      "host": "0c1f3b5e-2b7b-4f0e-8a51-4e1f0d8e2d6a",
      "uid": 12345,
      "configured": true,
      "enabled": true,
      "since": 1700000000.0
    }
  ],
  "unconnected_hosts": [
    {
      "host": "5d0b8d9e-8c3f-4e55-9a2b-6f4f2c1e7b3a",
      "label": "Lab DMM",
      "driver": "generic_ethernet2",
      "uri": "192.168.1.50:5025"
    }
  ]
}
```
`connected` counts the sensors, that stream data, `disabled` the sensors, whose configuration is disabled, and
`unconfigured` the sensors found without a valid configuration, e.g. a Tinkerforge bricklet that is not in the
database. `connected_sensors` lists all of them. `since` is the time the sensor was connected.

`unconnected` counts the sensor hosts in `unconnected_hosts`. These are the hosts served by this node, that have no
sensor connected, e.g. because the host is unreachable. Sensors discovered by their uid, like Tinkerforge bricklets, can
be connected to any host of any node. A missing bricklet can therefore only be found by comparing the configured
bricklets with the connected sensors of all nodes.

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
published, so `APPLICATION_LOG_LEVEL` (default `INFO`) decides, whether the `info` and `debug` lists are filled.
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

### Discovered devices
Each node with a `NODE_ID` publishes, which of its hosts found which device. A node without a `NODE_ID` does not publish
them. Each device found is published as a retained message to
`nodes/<NODE_ID>/hosts/<host_uuid>/devices/<device_uuid>`:
```json
{"started": 1700000000.0, "driver": "tinkerforge2", "uid": 125633, "device_type": "Humidity Bricklet 2.0", "host_label": "Lab", "seen_since": 1700000005.2}
```
* `<host_uuid>` is the id of the host config in the database and `<device_uuid>` the id of the sensor config of the
  device. The uid is not used to identify a device, because it can be changed in the device.
  * Generic sensors (Ethernet and GPIB) are published while their data is streamed, i.e. while their host is connected.
    `device_type` is the driver of the sensor and `uid` is `null`.
  * Tinkerforge bricklets and APQ LabNodes are not linked to a host in the database. A node finds them on every host of
    their driver. A LabNode uses its own uuid as the id of its sensor config. A Tinkerforge bricklet is published once
    its sensor config is found by its uid. Bricklets without a sensor config are not published.
  * The sensor config of a Tinkerforge bricklet is found by its uid, so a node serves each uid only once. If several
    hosts of a node have a brick or bricklet with the same uid, e.g. because a uid was changed, the device found first
    is served. The others are not served or published, and a warning naming the uid and the hosts is logged once. When
    the served device is gone, e.g. because it was unplugged or its host disconnected, a waiting device of another host
    is served instead.
* `driver` is the driver of the host. `uid` is informational only: the uid of a Tinkerforge bricklet in decimal or the
  serial number of a LabNode.
* `seen_since` is the Unix timestamp, when the device was found. It does not change, when the device is enumerated
  again.
* When the device is disconnected, its sensor config is removed, or the connection to its host is closed for any reason,
  the message is deleted by publishing an empty retained message.
* `started` is the start of the node, see `nodes/<NODE_ID>/info`. A node that crashed cannot delete its devices.
  A device is only current, while the node is online and the `started` of the device equals the `started` of the info.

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
