"""Add the location to the gadgets. A test migration, that changes each document with an iterative migration."""

# The names of the migrations start with a timestamp. The frozen snapshots are beanie documents.
# pylint: disable=invalid-name,too-few-public-methods,too-many-ancestors,unused-argument
from uuid import UUID, uuid4

from beanie import Document, free_fall_migration, iterative_migration
from pydantic import Field


class GadgetWithoutLocation(Document):
    """A frozen snapshot of a gadget before this migration"""

    id: UUID = Field(default_factory=uuid4)  # type: ignore[assignment]
    label: str

    class Settings:
        """The collection of the gadgets"""

        name = "Gadget"


class GadgetWithLocation(Document):
    """A frozen snapshot of a gadget after this migration"""

    id: UUID = Field(default_factory=uuid4)  # type: ignore[assignment]
    label: str
    location: str

    class Settings:
        """The collection of the gadgets"""

        name = "Gadget"


class Forward:
    """Add the location"""

    @iterative_migration()
    async def add_location(self, input_document: GadgetWithoutLocation, output_document: GadgetWithLocation):
        """All existing gadgets are in the lab"""
        output_document.location = "lab"


class Backward:
    """Remove the location"""

    @free_fall_migration(document_models=[GadgetWithLocation])
    async def remove_location(self, session):
        """Remove the field from all gadgets"""
        await GadgetWithLocation.get_motor_collection().update_many({}, {"$unset": {"location": ""}}, session=session)
