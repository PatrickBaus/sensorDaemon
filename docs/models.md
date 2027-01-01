# Models of the configuration database
The configuration database has two collections: `SensorHost` with the [hosts](../README.md#hosts) and `Sensor` with
the [sensors](#the-sensor-collection). Their models are a small package of their own in [`models/`](../models),
`kraken-config-models`. It only depends on [pydantic](https://docs.pydantic.dev/), not on pymongo, so other programs,
e.g. a web interface that edits the configs, can validate the documents with the same models as the daemon.

## Installation
Install the package from a release tag of this repository. It has the version of the daemon release it was taken from:

```bash
python3 -m pip install "kraken-config-models @ git+https://github.com/PatrickBaus/sensorDaemon@<tag>#subdirectory=models"
```

Without git, or to pin the package with a hash (`--require-hashes`), install it from the release tarball instead:

```bash
python3 -m pip install "kraken-config-models @ https://github.com/PatrickBaus/sensorDaemon/archive/refs/tags/<tag>.tar.gz#subdirectory=models"
```

## Collections
```python
from kraken_config_models import COLLECTIONS, SENSOR, SENSOR_HOST

for collection in COLLECTIONS:  # (SENSOR_HOST, SENSOR)
    print(collection.name, collection.model, collection.unique_indexes)
```

`COLLECTIONS` lists the MongoDB collections, the model of their documents and their unique indexes. Each index has its
`fields` and an optional `filter`: if it is set, the index only applies to the matching documents.

| Collection   | Model             | Unique                                                                             |
|--------------|-------------------|------------------------------------------------------------------------------------|
| `SensorHost` | `SensorHostModel` | `hostname` and `port` of the enabled hosts                                         |
|              |                   | `board`, `pad` and `sad` of the enabled `linux-gpib` hosts                         |
| `Sensor`     | `SENSOR_ADAPTER`  | The topics of the channels of the enabled sensors, across all types                |
|              |                   | `uid` of the `tinkerforge` sensors and of the `labnode` sensors, enabled or not    |
|              |                   | `host` of the `generic` sensors, enabled or not                                    |

The daemon creates the indexes, when it starts. If existing configs violate a unique index, the daemon logs them and
runs without the index until they are fixed. An index on the same fields with other options is replaced. If the
indexes cannot be created for another reason, the daemon logs it and serves the configs without them.

The ids of all documents are UUIDs, stored as `_id`. The models accept the id as `_id` and as `id`.

## The sensor collection
Each sensor has a `type` and a list of `channels`, one per reading. `SENSOR_ADAPTER` validates a document of any type
and returns the model of its type: `TinkerforgeSensor`, `LabnodeSensor` or `GenericSensor`.

```python
from kraken_config_models import SENSOR_ADAPTER

tinkerforge = SENSOR_ADAPTER.validate_python(
    {
        "_id": "00000000-0000-4000-8000-000000000001",
        "label": "Bench thermometer",
        "type": "tinkerforge",
        "uid": 4242,
        "channels": [{"sid": 0, "topic": "lab/bench/temperature", "unit": "°C", "interval": 1}],
    }
)
labnode = SENSOR_ADAPTER.validate_python(
    {
        "_id": "00000000-0000-4000-8000-000000000002",
        "label": "Laser controller",
        "type": "labnode",
        "uid": 7,
        "channels": [{"sid": -11, "topic": "lab/laser/current", "unit": "A", "interval": 1000, "timeout": 0.5}],
    }
)
generic = SENSOR_ADAPTER.validate_python(
    {
        "_id": "00000000-0000-4000-8000-000000000003",
        "label": "Multimeter",
        "type": "generic",
        "host": "00000000-0000-4000-8000-000000000004",
        "driver": "generic_scpi2",
        "interval": 0.5,
        "on_read": {"function": "query_number", "args": ["READ?"], "timeout": 1},
        "channels": [{"sid": 0, "topic": "lab/multimeter/voltage", "unit": "V"}],
    }
)
```

| Field           | Type                 | Required | Description                                                               |
|-----------------|----------------------|----------|---------------------------------------------------------------------------|
| `_id`           | all                  | no       | The id of the sensor, a UUID. It is the `uuid` of the published data. Default: a new one. |
| `type`          | all                  | yes      | `tinkerforge`, `labnode` or `generic`                                     |
| `label`         | all                  | yes      | A human-readable label of the sensor, or `null`                           |
| `description`   | all                  | no       | A description of the sensor                                               |
| `enabled`       | all                  | no       | A disabled sensor does not publish data. Default `true`.                  |
| `channels`      | all                  | no       | The channels, see below. The `sid` and the `topic` are unique within a sensor. |
| `uid`           | tinkerforge, labnode | yes      | The uid of the bricklet or the serial number of the LabNode, `0` to `2^32 - 1` |
| `host`          | generic              | yes      | The id of the [host](../README.md#hosts) the sensor is connected to       |
| `driver`        | generic              | yes      | The driver of the sensor, e.g. `generic_scpi2` or `hp3478a2`              |
| `interval`      | generic              | yes      | The time in seconds between two calls of `on_read`, `0` or greater        |
| `on_read`       | generic              | yes      | The function call, that reads the sensor. The value with the index `n` is published on the channel with the `sid` `n`. |
| `on_connect`    | all                  | no       | The function calls, that set up the sensor                                |
| `on_after_read` | generic              | no       | The function calls made after each read                                   |
| `on_disconnect` | generic              | no       | The function calls made, when the sensor is stopped                       |

A channel:

| Field                    | Type                 | Required | Description                                                      |
|--------------------------|----------------------|----------|------------------------------------------------------------------|
| `sid`                    | all                  | yes      | The number of the reading. For a LabNode the negative id of a getter |
| `topic`                  | all                  | yes      | The MQTT topic of the [data](mqtt.md#sensor-data), without wildcards |
| `unit`                   | all                  | no       | The unit of the data. Default `""`.                              |
| `description`            | all                  | no       | A description of the channel                                     |
| `interval`               | tinkerforge          | yes      | The callback period in seconds, `0` to `4294967.295`             |
| `trigger_only_on_change` | tinkerforge          | no       | Only send a value, that changed. Default `true`.                 |
| `interval`               | labnode              | yes      | The time in seconds between two reads, an integer, `0` to `2^32 - 1` |
| `timeout`                | labnode              | yes      | The timeout of a read in seconds, or `null`                      |

A function call (`FunctionCall`) has the name of a `function` of the driver, its `args` (a list, optional), its
`kwargs` (a mapping, optional) and a `timeout` in seconds or `null` (required). The daemon checks the calls against the
driver, when it starts the sensor. An invalid one stops the sensor.

## More settings per channel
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
