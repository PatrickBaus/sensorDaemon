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
from pydantic import BaseModel, ValidationError

from database.models import BaseDocument, FunctionCall, HostBaseModel, SensorHostModel, TimeStampedDocument

# The documents of the daemon and the plain models they are made of
DOCUMENTS: list[tuple[type[BaseDocument], type[BaseModel]]] = [
    (SensorHostModel, kraken_config_models.SensorHostModel),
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


def test_the_hosts_are_stored_in_the_collection_of_the_collection_metadata():
    """The hosts are stored in the collection, that the shared collection metadata describes."""
    assert SensorHostModel.collection is kraken_config_models.SENSOR_HOST


def test_the_id_is_stored_as_the_id_of_the_mongodb_document():
    """The id is read from the `_id` of a stored document. It keeps its name in the configs of the daemon."""
    uuid = UUID("00000000-0000-4000-8000-000000000001")
    stored = {"_id": uuid, "label": "Host", "hostname": "192.0.2.1", "port": 1, "pad": None, "driver": "labnode"}
    stored |= {"reconnect_interval": None}

    document = SensorHostModel.model_validate(stored)

    assert document.id == uuid
    by_name = {key: value for key, value in stored.items() if key != "_id"} | {"id": uuid}
    assert SensorHostModel.model_validate(by_name).id == uuid  # Set by its name
    assert "id" in document.model_dump() and "_id" not in document.model_dump()
    assert document.model_dump(by_alias=True)["_id"] == uuid


@pytest.mark.parametrize(
    "stored, address",
    [
        ({"driver": "linux-gpib", "hostname": 0, "port": 1, "pad": 5}, {"board": 0, "pad": 5, "sad": 0}),
        ({"driver": "linux-gpib", "board": 1, "pad": 5}, {"board": 1, "pad": 5, "sad": 0}),
        (
            {"driver": "labnode", "hostname": "192.0.2.1", "port": 1, "pad": 0, "sad": 0x60},
            {"hostname": "192.0.2.1", "port": 1, "sad": 0},
        ),
        (
            {"driver": "prologix_gpib2", "hostname": "192.0.2.1", "port": 1, "pad": 5, "sad": 0x60},
            {"hostname": "192.0.2.1", "port": 1, "pad": 5, "sad": 0x60},
        ),
    ],
)
def test_the_daemon_reads_the_address_of_a_host_that_was_not_migrated(stored, address):
    """The board of a Linux-GPIB host may be stored as its hostname, and other hosts may have an unused GPIB address."""
    host = SensorHostModel.model_validate(stored | {"label": "Host", "reconnect_interval": 1})

    fields = {"hostname", "port", "board", "pad", "sad"}
    assert host.model_dump(include=fields, exclude_none=True) == address


def test_an_invalid_document_is_not_a_host():
    """Only a mapping can be a stored host."""
    with pytest.raises(ValidationError):
        SensorHostModel.model_validate(None)
