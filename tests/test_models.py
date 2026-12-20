"""
Unit tests for the database models of the daemon. The fields and validators are tested with the plain pydantic models in
models/tests, these tests cover what the documents of the daemon add.
"""

import time
from datetime import UTC, datetime
from typing import assert_type
from uuid import UUID

import kraken_config_models
import pytest
from bson import ObjectId
from pydantic import BaseModel, ValidationError

from database.models import (
    BaseDocument,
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
DOCUMENTS: list[tuple[type[BaseDocument], type[BaseModel]]] = [
    (SensorHostModel, kraken_config_models.SensorHostModel),
    (TinkerforgeSensorModel, kraken_config_models.TinkerforgeSensorModel),
    (LabnodeSensorModel, kraken_config_models.LabnodeSensorModel),
    (GenericSensorModel, kraken_config_models.GenericSensorModel),
]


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
    """The documents have the fields, defaults and constraints of the shared models, in the same order."""
    assert issubclass(document, BaseDocument)
    assert issubclass(document, model)
    assert list(document.model_fields) == list(model.model_fields)
    for name, field in document.model_fields.items():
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
def test_the_collections_are_those_of_the_collection_metadata(document, collection):
    """Each document is stored in the collection, that the shared collection metadata describes."""
    assert document.collection is collection


def test_the_id_is_stored_as_the_id_of_the_mongodb_document():
    """The id is read from the `_id` of a stored document. It keeps its name in the configs of the daemon."""
    uuid = UUID("00000000-0000-4000-8000-000000000001")
    stored = {"_id": uuid, "label": "Bricklet", "uid": 1, "config": {}}

    document = TinkerforgeSensorModel.model_validate(stored)

    assert document.id == uuid
    assert (
        TinkerforgeSensorModel.model_validate({"id": uuid, "label": "Bricklet", "uid": 1, "config": {}}).id == uuid
    )  # Set by its name
    assert list(document.model_dump())[0] == "id" and "_id" not in document.model_dump()
    assert document.model_dump(by_alias=True)["_id"] == uuid


@pytest.mark.parametrize(
    "document,config_model",
    [(TinkerforgeSensorModel, TinkerforgeSensorConfigModel), (LabnodeSensorModel, LabnodeSensorConfigModel)],
)
def test_a_unit_may_be_the_object_id_of_a_unit_document(document, config_model):
    """Old configs reference a unit document by its ObjectId instead of naming the unit. It is read as a hex string."""
    unit = ObjectId("0123456789abcdef01234567")
    device = document.model_validate(
        {"label": None, "uid": 1, "config": {"0": {"interval": 1, "topic": "sensors/t", "unit": unit, "timeout": None}}}
    )
    assert isinstance(device.config["0"], config_model)
    assert device.config["0"].unit == "0123456789abcdef01234567" == str(unit)  # The unit, that the drivers publish
    assert device.config["0"].model_dump()["unit"] == "0123456789abcdef01234567"
    assert config_model(interval=1, topic="sensors/t", unit="K", timeout=None).unit == "K"
    with pytest.raises(ValidationError, match="unit"):
        config_model(interval=1, topic="sensors/t", unit=1, timeout=None)
    with pytest.raises(ValidationError, match="topic"):
        config_model(interval=1, topic="", unit=unit, timeout=None)
