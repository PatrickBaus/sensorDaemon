"""Rename the label of the gadgets to name. A test migration, that changes each document on its own."""

# The names of the migrations start with a timestamp
# pylint: disable=invalid-name
from typing import Any


async def forward(database: Any, session: Any) -> None:
    """Rename the label of each gadget"""
    async for gadget in database.Gadget.find({"label": {"$exists": True}}, session=session):
        await database.Gadget.update_one(
            {"_id": gadget["_id"]}, {"$set": {"name": gadget["label"]}, "$unset": {"label": ""}}, session=session
        )


async def backward(database: Any, session: Any) -> None:
    """Rename the name of all gadgets back to label"""
    await database.Gadget.update_many({}, {"$rename": {"name": "label"}}, session=session)
