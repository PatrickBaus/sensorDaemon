"""
Unit tests for the database models of the daemon. The fields and validators are tested with the plain pydantic models in
models/tests, these tests cover what the documents of the daemon add.
"""

from typing import assert_type
from uuid import UUID

import kraken_config_models
import pytest
from pydantic import BaseModel

from database.models import BaseDocument, SensorHostModel

# The documents of the daemon and the plain models they are made of
DOCUMENTS: list[tuple[type[BaseDocument], type[BaseModel]]] = [
    (SensorHostModel, kraken_config_models.SensorHostModel),
]


def test_mypy_checks_the_use_of_the_shared_models():
    """
    The models package is installed in editable mode, through an import hook that mypy cannot follow. mypy reads it
    from models/ instead (mypy_path in pyproject.toml). Otherwise mypy would silently treat it as Any, and this
    assert_type() would fail the type check, not the test.
    """
    assert_type(kraken_config_models.SENSOR_HOST.unique_fields, tuple[str, ...])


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
