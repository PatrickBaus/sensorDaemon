"""
Give each host of the collection SensorHost the address its driver uses: a hostname and port, a GPIB address, or both.

* The board of a `linux-gpib` host moves from `hostname` to `board`. The port, which the driver never used, is removed.
  A host, that has a board and no hostname, keeps its board.
* The GPIB address of a host, that is not connected by GPIB, is removed: `pad` is set to null and `sad` to 0. The
  drivers never used it. Each one is logged, because the rollback cannot restore it.
* A secondary address (`sad`) of null, or a missing one, becomes 0, for every host. Both disable it, but the unique
  index of the GPIB addresses tells them apart.

The hosts of a Prologix controller keep both addresses, and those with an unknown driver keep theirs.
The values are not validated: a host without an address, that its driver needs, is ignored by the daemon and logged.

The unique index on (hostname, port) of the old schema does not allow two enabled hosts without a hostname, and an index
cannot be dropped in a transaction. The hostname and port of the `linux-gpib` hosts are therefore removed after the
commit, once the index is dropped. The daemon creates the indexes of the new schema afterwards.

The rollback moves the board back to `hostname` in the same way. The old schema needs a port, and the hostname and port
of the enabled hosts must be unique, so the port is calculated from the GPIB address.
"""

# The names of the migrations start with a timestamp
# pylint: disable=invalid-name
import logging
from typing import Any

ENABLED = False

HOST_COLLECTION = "SensorHost"
GPIB_DRIVER = "linux-gpib"
# The drivers, that use neither a primary nor a secondary GPIB address
NETWORK_DRIVERS = ["tinkerforge2", "labnode", "generic_ethernet2"]


async def _drop_unique_indexes(database: Any, fields: tuple[str, ...]) -> None:
    """Drop the unique indexes on the fields. The daemon creates those of its schema again."""
    collection = database[HOST_COLLECTION]
    for name, index in (await collection.index_information()).items():
        if index.get("unique") and tuple(field for field, _ in index["key"]) == fields:
            await collection.drop_index(name)


async def forward(database: Any, session: Any) -> None:
    """Copy the board of the Linux-GPIB hosts to its own field and remove the unused GPIB addresses."""
    hosts = database[HOST_COLLECTION]
    await hosts.update_many(
        {"driver": GPIB_DRIVER},
        [{"$set": {"board": {"$ifNull": ["$hostname", "$board"]}}}],
        session=session,
    )

    # A secondary address of 0 is a disabled one
    unused = {"driver": {"$in": NETWORK_DRIVERS}, "$or": [{"pad": {"$ne": None}}, {"sad": {"$nin": [None, 0]}}]}
    async for host in hosts.find(unused, session=session):
        logging.getLogger(__name__).warning(
            "Removing the unused GPIB address (pad: %s, sad: %s) of the host %r (%s) with the driver %s.",
            host.get("pad"),
            host.get("sad"),
            host.get("label"),
            host["_id"],
            host["driver"],
        )
    await hosts.update_many(unused, {"$set": {"pad": None, "sad": 0}}, session=session)
    await hosts.update_many({"sad": None}, {"$set": {"sad": 0}}, session=session)


async def after_forward(database: Any) -> None:
    """Remove the hostname and port of the Linux-GPIB hosts. It is safe to run again."""
    hosts = database[HOST_COLLECTION]
    moved = {"driver": GPIB_DRIVER, "board": {"$exists": True}, "hostname": {"$ne": None}}
    if await hosts.count_documents(moved):
        await _drop_unique_indexes(database, ("hostname", "port"))
        await hosts.update_many(moved, {"$unset": {"hostname": "", "port": ""}})


async def backward(database: Any, session: Any) -> None:
    """Copy the board of the Linux-GPIB hosts back to the hostname and add the fields, that the old schema needs."""
    hosts = database[HOST_COLLECTION]
    pad = {"$cond": [{"$isNumber": "$pad"}, "$pad", 0]}
    sad = {"$cond": [{"$isNumber": "$sad"}, "$sad", 0]}
    await hosts.update_many(
        {"driver": GPIB_DRIVER},
        [{"$set": {"hostname": "$board", "port": {"$add": [1, {"$multiply": [pad, 128]}, sad]}}}],
        session=session,
    )
    await hosts.update_many({"pad": {"$exists": False}}, {"$set": {"pad": None}}, session=session)


async def after_backward(database: Any) -> None:
    """Remove the board of the Linux-GPIB hosts, once the unique index of the GPIB addresses, that needs it, is gone."""
    await _drop_unique_indexes(database, ("board", "pad", "sad"))
    await database[HOST_COLLECTION].update_many({"driver": GPIB_DRIVER}, {"$unset": {"board": ""}})
