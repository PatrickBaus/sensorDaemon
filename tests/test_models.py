"""
Unit tests for the database models of the daemon. The fields and validators are tested with the plain pydantic models in
models/tests, these tests cover what the beanie documents add.
"""

import time
from datetime import UTC, datetime
from typing import Any, assert_type

import kraken_config_models
import pymongo
import pytest
import pytest_asyncio
from beanie import Document, PydanticObjectId, init_beanie
from mongomock_motor import AsyncMongoMockClient, AsyncMongoMockDatabase
from pydantic import BaseModel, ValidationError

from database.models import (
    FunctionCall,
    GenericSensorModel,
    HostBaseModel,
    LabnodeSensorConfigModel,
    LabnodeSensorModel,
    SensorHostModel,
    TimeStampedDocument,
    TinkerforgeSensorConfigModel,
    TinkerforgeSensorModel,
)

# The documents of the daemon and the plain models they are made of
DOCUMENTS: list[tuple[type[Document], type[BaseModel]]] = [
    (SensorHostModel, kraken_config_models.SensorHostModel),
    (TinkerforgeSensorModel, kraken_config_models.TinkerforgeSensorModel),
    (LabnodeSensorModel, kraken_config_models.LabnodeSensorModel),
    (GenericSensorModel, kraken_config_models.GenericSensorModel),
]


@pytest_asyncio.fixture(name="beanie_database", autouse=True)
async def beanie_database_fixture():
    """Beanie validates documents only after it was initialized, so the tests do not depend on the ones before."""
    database: AsyncMongoMockDatabase[dict[str, Any]] = AsyncMongoMockClient(uuidRepresentation="standard").sensor_config
    await init_beanie(
        database=database, document_models=[TimeStampedDocument] + [document for document, _ in DOCUMENTS]
    )
    return database


def test_timestamps_are_set_when_a_document_is_created():
    """date_created and date_modified default to the creation time, not to the time the module was imported."""
    first = TimeStampedDocument.model_construct()
    time.sleep(0.01)
    second = TimeStampedDocument.model_construct()

    assert first.date_created < second.date_created
    assert first.date_modified < second.date_modified
    assert abs((datetime.now(UTC) - second.date_created).total_seconds()) < 5


@pytest.mark.parametrize("create", [TimeStampedDocument.model_construct, TimeStampedDocument])
def test_a_new_document_is_created_and_modified_at_the_same_time(create):
    """Without a modification date, date_modified is the creation date, not a second, slightly later timestamp."""
    for _ in range(100):
        document = create()
        assert document.date_modified == document.date_created


def test_mypy_checks_the_use_of_the_shared_models():
    """
    The models package is installed in editable mode, through an import hook that mypy cannot follow. mypy reads it
    from models/ instead (mypy_path in pyproject.toml). Otherwise mypy would silently treat it as Any, and this
    assert_type() would fail the type check, not the test.
    """
    assert_type(kraken_config_models.SENSOR_HOST.unique_fields, tuple[str, ...])


def test_the_shared_models_are_used_as_they_are():
    """Function calls and hosts are not stored as documents of their own, so the daemon uses the plain models."""
    assert FunctionCall is kraken_config_models.FunctionCall
    assert HostBaseModel is kraken_config_models.HostBaseModel


@pytest.mark.parametrize("document,model", DOCUMENTS)
def test_the_documents_have_the_fields_of_the_shared_models(document, model):
    """The documents are beanie documents with the fields, defaults and constraints of the shared models."""
    assert issubclass(document, Document)
    assert issubclass(document, model)
    fields = {name: field for name, field in document.model_fields.items() if name != "revision_id"}
    assert list(fields) == list(model.model_fields)
    for name, field in fields.items():
        assert (field.default, field.metadata, field.default_factory) == (
            model.model_fields[name].default,
            model.model_fields[name].metadata,
            model.model_fields[name].default_factory,
        ), name


@pytest.mark.parametrize(
    "document,collection",
    [
        (SensorHostModel, kraken_config_models.SENSOR_HOST),
        (TinkerforgeSensorModel, kraken_config_models.TINKERFORGE_SENSOR),
        (LabnodeSensorModel, kraken_config_models.LABNODE_SENSOR),
        (GenericSensorModel, kraken_config_models.GENERIC_SENSOR),
    ],
)
@pytest.mark.asyncio
async def test_the_collections_are_those_of_the_collection_metadata(beanie_database, document, collection):
    """Beanie creates the collections and the unique indexes, that the shared collection metadata describes."""
    assert document.get_collection_name() == collection.name
    indexes = await beanie_database[collection.name].index_information()
    unique_indexes = [
        (tuple(field for field, _ in index["key"]), index.get("partialFilterExpression"))
        for index in indexes.values()
        if index.get("unique")
    ]
    assert unique_indexes == [(collection.unique_fields, collection.unique_filter)]


@pytest.mark.asyncio
async def test_only_one_enabled_host_may_use_a_hostname_and_port():
    """A hostname may move to another device, so a disabled host may keep it. Two enabled hosts may not share it."""
    host: dict[str, Any] = {
        "hostname": "192.0.2.1",
        "port": 1234,
        "pad": None,
        "driver": "generic_ethernet2",
        "reconnect_interval": 1,
        "label": "Host",
    }
    await SensorHostModel(**host, enabled=True).insert()
    await SensorHostModel(**host, enabled=False).insert()
    await SensorHostModel(**host, enabled=False).insert()
    await SensorHostModel(**{**host, "port": 1235}, enabled=True).insert()
    with pytest.raises(pymongo.errors.DuplicateKeyError):
        await SensorHostModel(**host, enabled=True).insert()


@pytest.mark.parametrize(
    "document,config_model",
    [(TinkerforgeSensorModel, TinkerforgeSensorConfigModel), (LabnodeSensorModel, LabnodeSensorConfigModel)],
)
def test_a_unit_may_be_the_object_id_of_a_unit_document(document, config_model):
    """Old configs reference a unit document by its ObjectId instead of naming the unit."""
    unit = PydanticObjectId("0123456789abcdef01234567")
    device = document.model_validate(
        {"label": None, "uid": 1, "config": {"0": {"interval": 1, "topic": "sensors/t", "unit": unit, "timeout": None}}}
    )
    assert isinstance(device.config["0"], config_model)
    assert device.config["0"].unit == unit
    assert device.config["0"].model_dump()["unit"] == unit
    with pytest.raises(ValidationError, match="topic"):
        config_model(interval=1, topic="", unit=unit, timeout=None)
