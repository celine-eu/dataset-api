"""`backend_config.options`: settings a backend plugin reads for itself.

The field is additive. The import CLI sends, and `POST /admin/catalogue` stores, a
full `model_dump()` of the entry, so a plain new field would have put
`"options": null` into every payload and every stored row. These tests pin that an
entry stating no `options` dumps, travels and is stored exactly as it was before
the field existed, and that one stating them keeps them through the import path.

The `PINNED_*` strings were produced by the code before `options` existed.
"""
from __future__ import annotations

import json

import yaml
from sqlalchemy import text

from celine.dataset.api.catalogue.schema import BackendConfig, CatalogueImportModel
from celine.dataset.cli.import_catalogue import validate_catalogue_payload
from celine.dataset.security.auth import get_current_user
from celine.dataset.security.models import AuthenticatedUser

PINNED_POSTGRES = (
    '{"table": "dataset_api.pinned", "path": null, "format": null, '
    '"public_url": null, "size_bytes": null, "base_url": null, '
    '"fiware_service": null, "fiware_service_path": null, "entity_type": null}'
)
PINNED_TSDB = (
    '{"table": null, "path": null, "format": null, "public_url": null, '
    '"size_bytes": null, "base_url": "http://tsdb.example.org", '
    '"fiware_service": null, "fiware_service_path": null, "entity_type": "Meter"}'
)

POSTGRES_ENTRY = {
    "dataset_id": "pinned",
    "title": "P",
    "backend_type": "postgres",
    "backend_config": {"table": "dataset_api.pinned"},
}
TSDB_ENTRY = {
    "dataset_id": "datasets.ext.tsdb",
    "title": "T",
    "backend_type": "quantumleap",
    "backend_config": {"base_url": "http://tsdb.example.org", "entity_type": "Meter"},
}

OPTIONS = {"engine": "example", "limits": {"rows": 500}, "fields": ["a", "b"]}


def _admin(client) -> None:
    client._transport.app.dependency_overrides[get_current_user] = lambda: (
        AuthenticatedUser(sub="svc", scopes=["dataset.admin"])
    )


async def _stored(test_session, dataset_id: str) -> str:
    res = await test_session.execute(
        text(
            "SELECT backend_config::text FROM dataset_api.datasets_entries "
            "WHERE dataset_id = :id"
        ),
        {"id": dataset_id},
    )
    return res.scalar_one()


# ---------------------------------------------------------------------------
# Without options: byte-identical to before
# ---------------------------------------------------------------------------


def test_an_entry_without_options_dumps_as_before() -> None:
    payload = CatalogueImportModel(datasets=[POSTGRES_ENTRY, TSDB_ENTRY]).model_dump()
    configs = [ds["backend_config"] for ds in payload["datasets"]]
    assert json.dumps(configs[0]) == PINNED_POSTGRES
    assert json.dumps(configs[1]) == PINNED_TSDB
    assert "options" not in json.dumps(payload)


def test_the_json_dump_without_options_is_as_before() -> None:
    dumped = BackendConfig(table="dataset_api.pinned").model_dump_json()
    assert dumped == json.dumps(json.loads(PINNED_POSTGRES), separators=(",", ":"))


async def test_an_import_without_options_is_stored_as_before(client, test_session):
    await test_session.execute(text("CREATE TABLE dataset_api.pinned (id INTEGER)"))
    await test_session.commit()
    _admin(client)
    # What the CLI sends, built the way it builds it.
    payload = CatalogueImportModel(datasets=[POSTGRES_ENTRY, TSDB_ENTRY]).model_dump()
    resp = await client.post("/admin/catalogue", json=payload)
    assert resp.status_code == 200, resp.text
    assert await _stored(test_session, "pinned") == PINNED_POSTGRES
    assert await _stored(test_session, "datasets.ext.tsdb") == PINNED_TSDB


# ---------------------------------------------------------------------------
# With options: kept through the import path
# ---------------------------------------------------------------------------


def test_options_are_kept_as_given() -> None:
    config = BackendConfig(table="t", options=OPTIONS)
    assert config.model_dump()["options"] == OPTIONS
    # An explicit empty mapping is a statement, not an absence.
    assert BackendConfig(options={}).model_dump()["options"] == {}


async def test_options_round_trip_from_the_catalogue_yaml_to_the_stored_entry(
    client, test_session
):
    await test_session.execute(text("CREATE TABLE dataset_api.with_opts (id INTEGER)"))
    await test_session.commit()
    catalogue_yaml = """
datasets:
  with_opts:
    title: With options
    backend_type: postgres
    backend_config:
      table: dataset_api.with_opts
      options:
        engine: example
        limits: {rows: 500}
        fields: [a, b]
"""
    raw = yaml.safe_load(catalogue_yaml)["datasets"]
    models = validate_catalogue_payload(raw, strict=True)
    payload = CatalogueImportModel(datasets=models).model_dump()
    assert payload["datasets"][0]["backend_config"]["options"] == OPTIONS

    _admin(client)
    resp = await client.post("/admin/catalogue", json=payload)
    assert resp.status_code == 200, resp.text

    stored = json.loads(await _stored(test_session, "with_opts"))
    assert stored["options"] == OPTIONS
    assert stored["table"] == "dataset_api.with_opts"
    # The stored entry reads back into the same model.
    assert BackendConfig.model_validate(stored) == models[0].backend_config


async def test_a_reimport_without_options_removes_them(client, test_session):
    """Import overwrites every field, `options` included."""
    await test_session.execute(text("CREATE TABLE dataset_api.pinned (id INTEGER)"))
    await test_session.commit()
    _admin(client)
    with_opts = {
        **POSTGRES_ENTRY,
        "backend_config": {"table": "dataset_api.pinned", "options": OPTIONS},
    }
    for entry in (with_opts, POSTGRES_ENTRY):
        payload = CatalogueImportModel(datasets=[entry]).model_dump()
        resp = await client.post("/admin/catalogue", json=payload)
        assert resp.status_code == 200, resp.text
    assert await _stored(test_session, "pinned") == PINNED_POSTGRES
