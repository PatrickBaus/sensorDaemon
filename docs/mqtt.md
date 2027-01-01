# MQTT topics
What `LabKraken` publishes to the MQTT broker: the [data of the sensors](#sensor-data) and, below `nodes/<NODE_ID>/`,
the status of the node.

| Topic                                                         | Retained | Content                                    |
|---------------------------------------------------------------|----------|--------------------------------------------|
| the topic of a channel of a sensor                            | no       | [A reading](#sensor-data)                  |
| `nodes/<NODE_ID>/info`                                        | yes      | [The node](#node)                          |
| `nodes/<NODE_ID>/online`                                      | yes      | [`true` or `false`](#node)                 |
| `nodes/<NODE_ID>/statistics/load`                             | no       | [The load of the node](#load)              |
| `nodes/<NODE_ID>/statistics/sensors`                          | no       | [The number of sensors](#sensors)          |
| `nodes/<NODE_ID>/statistics/datagrams`                        | no       | [The number of datagrams](#datagrams)      |
| `nodes/<NODE_ID>/logs/<level>`                                | yes      | [The last log entries](#logs)              |
| `nodes/<NODE_ID>/hosts/<host_uuid>/info`                      | yes      | [A host](#hosts)                           |
| `nodes/<NODE_ID>/hosts/<host_uuid>/online`                    | yes      | [`true` or `false`](#hosts)                |
| `nodes/<NODE_ID>/hosts/<host_uuid>/devices/<device_uuid>/info`   | yes   | [A device](#devices)                       |
| `nodes/<NODE_ID>/hosts/<host_uuid>/devices/<device_uuid>/online` | yes   | [`true` or `false`](#devices)              |
| `nodes/announce`                                              |          | [Subscribed to by the nodes](#announce)    |

The topics below `nodes/` are only published by a node with a `NODE_ID`. All payloads are JSON.

## Sensor data
Each reading is published with QoS 2 to the topic of its channel in the
[sensor config](models.md#the-sensor-collection):
```json
{"timestamp": 1700000000.0, "uuid": "a4777632-3de5-4682-a0a7-3f86d879c74d", "sid": 0, "value": 21.53, "unit": "°C"}
```
* `timestamp` is the Unix timestamp, when the node received the reading.
* `uuid` is the id of the sensor config and `sid` the `sid` of the channel. Together they identify the data.
* `value` is the reading. Its type depends on the sensor. An instrument, that reports an overload, may send the tokens
  `NaN`, `Infinity` or `-Infinity`, which are not part of the JSON standard.
* `unit` is the unit of the channel. It may be empty.

## Node
`nodes/<NODE_ID>/info` describes the node:
```json
{"label": "Lab 1", "hostname": "lab1-pi", "address": "192.0.2.23", "version": "5.1.0", "started": 1700000000.0}
```
`label` is the human-readable label of the node, set by `NODE_LABEL`. `started` is the Unix timestamp of the start of
the node. `address` is `NODE_ADDRESS`, or the address of `NODE_HOSTNAME`, if that is set, or the local address used to
reach the broker. Loopback addresses are skipped. Inside a container without `NODE_HOSTNAME` and `NODE_ADDRESS`, it is
`null`, because the address of the container is never published.

`nodes/<NODE_ID>/online` is `true` or `false`. The node publishes `true` when it connects to the broker and `false` when
it shuts down. If the node loses its connection to the broker, the broker publishes `false` as the last will of the
node.

### Announce
A client asks all nodes to publish their info, their online state, their [hosts and devices](#hosts-and-devices) and
their [logs](#logs) again by publishing any message to `nodes/announce`, e.g. `mosquitto_pub -t nodes/announce -n`. A
client subscribed to `nodes/#` should do this after subscribing, because some brokers, e.g. RabbitMQ, do not deliver
retained messages to subscriptions with wildcards. It would not learn about the nodes, that are already running,
otherwise. A node answers the first request at once. Further requests within 5 seconds are answered once, at the end of
these 5 seconds.

## Statistics
The statistics are published every `NODE_STATUS_INTERVAL` seconds (default `10`). They are not retained, because they
are of no interest while the node is down. A client receives them within one interval after subscribing.

### Load
`nodes/<NODE_ID>/statistics/load`:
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
`nodes/<NODE_ID>/statistics/sensors`:
```json
{"connected": 12, "disabled": 1, "unconfigured": 2, "unconnected": 1}
```
`connected` counts the sensors, that stream data, `disabled` the sensors, whose configuration is disabled, and
`unconfigured` the sensors found without a valid configuration, e.g. a Tinkerforge bricklet that is not in the
database. `unconnected` counts the enabled hosts served by this node, whose transport is not connected, e.g. because the
host is unreachable. The hosts and the sensors themselves are published as [hosts and devices](#hosts-and-devices).

### Datagrams
`nodes/<NODE_ID>/statistics/datagrams`:
```json
{"rate": 12.5, "received": 104523, "published": 104520, "dropped": 0, "queued": 3}
```
`rate` is the number of datagrams published per second since the last status update. `received` counts the
datagrams received from the sensors, `published` those sent to the broker and `dropped` those that could not be sent,
e.g. because they could not be serialized, all since the start of the node. `queued` is the number of datagrams
waiting to be sent. It grows while the broker is unreachable.

## Logs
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
published again, when a client asks for it via [`nodes/announce`](#announce).

## Hosts and devices
Each node publishes the hosts it serves and the devices its hosts found as retained messages below
`nodes/<NODE_ID>/hosts/<host_uuid>/`. `<host_uuid>` is the id of the [host config](../README.md#hosts) in the database.
Each host and each device has two topics: `info` describes it and `online` is `true` or `false`.

### Hosts
A node serves the hosts assigned to it and the hosts not assigned to any node.

`nodes/<NODE_ID>/hosts/<host_uuid>/info` describes the host:
```json
{"label": "Lab", "driver": "tinkerforge2", "address": "192.0.2.10:4223", "enabled": true, "started": 1700000002.1, "node_started": 1700000000.0}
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

### Devices
`nodes/<NODE_ID>/hosts/<host_uuid>/devices/<device_uuid>/info` describes a device found by the host:
```json
{"label": "Lab humidity", "driver": "Humidity Bricklet 2.0", "enabled": true, "uid": 123456, "device_type": 283, "configured": true, "started": 1700000005.2, "node_started": 1700000000.0}
```
* `<device_uuid>` is the id of the sensor config of the device. The uid is not used to identify a device, because it
  can be changed in the device. A Tinkerforge device without a sensor config is published by a name-based uuid
  (version 5) of its uid instead: `uuid5(UNCONFIGURED_DEVICE_NAMESPACE, "tinkerforge:<uid>")`, see
  [`device_presence.py`](../device_presence.py). It is the same on every node and after every restart.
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

### Stale messages
`node_started` is the start of the node, see `started` in `nodes/<NODE_ID>/info`. A node that crashed or lost its
connection to the broker cannot delete its hosts and devices. A shut-down node does not wait for them to be deleted
either. A host or device is only current, while the node is online and its `node_started` equals the `started` of the
node info. A client should ignore the `online` state of a host or device, whose info is not current.

All hosts and devices are published again, when the node reconnects to the broker, and when a client asks for them via
[`nodes/announce`](#announce).
