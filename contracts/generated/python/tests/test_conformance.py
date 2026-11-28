"""Cross-language conformance: the shared examples in contracts/examples must
validate against the source JSON Schemas AND the generated Pydantic models, and the
invalid examples must be rejected by both."""

import json
from pathlib import Path
from typing import Any

import pytest
from jsonschema import Draft202012Validator, FormatChecker
from pydantic import BaseModel, ValidationError
from referencing import Registry, Resource

from vigil_contracts import models

CONTRACTS = Path(__file__).resolve().parents[3]
SCHEMAS = CONTRACTS / "schemas"
EXAMPLES = CONTRACTS / "examples"

TITLE_TO_FILE = {
    json.loads(p.read_text())["title"]: p for p in SCHEMAS.glob("*.schema.json")
}


def _registry() -> Registry[Any]:
    resources = []
    for path in SCHEMAS.glob("*.schema.json"):
        doc = json.loads(path.read_text())
        resources.append((doc["$id"], Resource.from_contents(doc)))
    return Registry().with_resources(resources)


REGISTRY = _registry()


def _validator(type_name: str) -> Draft202012Validator:
    schema = json.loads(TITLE_TO_FILE[type_name].read_text())
    return Draft202012Validator(schema, registry=REGISTRY, format_checker=FormatChecker())


def _model(type_name: str) -> type[BaseModel]:
    model: object = getattr(models, type_name)
    assert isinstance(model, type)
    assert issubclass(model, BaseModel)
    return model


VALID = sorted((EXAMPLES / "valid").glob("*.json"))
INVALID = sorted((EXAMPLES / "invalid").glob("*.json"))


def test_every_top_level_contract_has_a_valid_example() -> None:
    assert {p.stem for p in VALID} == set(TITLE_TO_FILE) - {"Common"}


@pytest.mark.parametrize("path", VALID, ids=lambda p: p.stem)
def test_valid_example(path: Path) -> None:
    type_name = path.stem
    raw = path.read_text()
    _validator(type_name).validate(json.loads(raw))

    model = _model(type_name)
    parsed = model.model_validate_json(raw)
    dumped = parsed.model_dump(mode="json", by_alias=True, exclude_none=True)
    # Round trip: what we emit is itself schema-valid and parses back identically.
    _validator(type_name).validate(dumped)
    assert model.model_validate(dumped) == parsed
    assert set(dumped) == set(json.loads(raw))


@pytest.mark.parametrize("path", INVALID, ids=lambda p: p.stem)
def test_invalid_example_rejected(path: Path) -> None:
    type_name = path.name.split(".")[0]
    payload = json.loads(path.read_text())
    assert list(_validator(type_name).iter_errors(payload)), "schema accepted invalid example"
    with pytest.raises(ValidationError):
        _model(type_name).model_validate(payload)
