"""Rename the label of the gadgets to name. A test migration, that changes all documents with a single query."""

# The names of the migrations start with a timestamp. The frozen snapshots are beanie documents.
# pylint: disable=invalid-name,too-few-public-methods,too-many-ancestors,unused-argument
from uuid import UUID, uuid4

from beanie import Document, free_fall_migration
from pydantic import Field


class Gadget(Document):
    """A frozen snapshot of a gadget after this migration"""

    id: UUID = Field(default_factory=uuid4)  # type: ignore[assignment]
    name: str
    location: str

    class Settings:
        """The collection of the gadgets"""

        name = "Gadget"


class Forward:
    """Rename the label to name"""

    @free_fall_migration(document_models=[Gadget])
    async def rename_label(self, session):
        """Rename the field of all gadgets"""
        await Gadget.get_motor_collection().update_many({}, {"$rename": {"label": "name"}}, session=session)


class Backward:
    """Rename the name to label"""

    @free_fall_migration(document_models=[Gadget])
    async def rename_name(self, session):
        """Rename the field of all gadgets"""
        await Gadget.get_motor_collection().update_many({}, {"$rename": {"name": "label"}}, session=session)
