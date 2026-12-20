"""Add the location to the gadgets. A test migration, that changes some documents with a query."""

# The names of the migrations start with a timestamp
# pylint: disable=invalid-name
from typing import Any


async def forward(database: Any, session: Any) -> None:
    """All existing gadgets are in the lab"""
    await database.Gadget.update_many({"location": {"$exists": False}}, {"$set": {"location": "lab"}}, session=session)


async def backward(database: Any, session: Any) -> None:
    """Remove the location from all gadgets"""
    await database.Gadget.update_many({}, {"$unset": {"location": ""}}, session=session)
