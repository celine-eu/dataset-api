"""Output renderers on `POST /query`: chosen on request only (OR-01 … OR-06).

A CSV renderer is registered for these tests the way a plugin would register
one. It proves the group end to end: selection by `?format=` and by `Accept`, a
`400` for an unknown format, a renderer's `406` refusal, and that a renderer
sees only the rows the row filters left. Without `format` or an `Accept` naming
it, the response is the built-in JSON, byte for byte.
"""
from __future__ import annotations

import csv
import io
import json
import logging
from typing import Sequence

import pytest
from fastapi import Request
from fastapi.responses import Response
from sqlalchemy import text

from celine.dataset.db.models.dataset_entry import DatasetEntry
from celine.dataset.ext import (
    DatasetQueryResult,
    RendererRefused,
    get_renderer_registry,
)
from celine.dataset.api.dataset_query import renderers as renderers_module
from tests.conftest import MEMBER_CLAIMS

pytestmark = pytest.mark.usefixtures("as_member")

DATASET = "ds_render"
TABLE = "dataset_api.render_table"
OTHER = "ds_render_other"
OTHER_TABLE = "dataset_api.render_other_table"
SQL = f"SELECT id, city, owner FROM {DATASET} ORDER BY id"

#: What `POST /query` answered for `SQL` before renderers existed, byte for byte
#: (checked against v1.11.0). The member sees rows 1 and 3 only: the row filter
#: matches `owner` to the caller's `sub`.
JSON_BODY = (
    '{"items":['
    f'{{"id":1,"city":"Milan","owner":"{MEMBER_CLAIMS["sub"]}"}},'
    f'{{"id":3,"city":"Rome","owner":"{MEMBER_CLAIMS["sub"]}"}}'
    '],"offset":0,"limit":100,"count":2,"total":2}'
).encode()


class CsvRenderer:
    """A minimal renderer, as a plugin would write it."""

    name = "csv"
    media_type = "text/csv"

    def __init__(self) -> None:
        self.seen: list[str] = []

    def render(
        self,
        result: DatasetQueryResult,
        datasets: Sequence[DatasetEntry],
        request: Request,
    ) -> Response:
        if len(datasets) != 1:
            raise RendererRefused("CSV renders one dataset at a time")
        self.seen = [d.dataset_id for d in datasets]
        out = io.StringIO()
        columns = list(result.items[0]) if result.items else []
        writer = csv.DictWriter(out, fieldnames=columns, lineterminator="\n")
        writer.writeheader()
        writer.writerows(result.items)
        return Response(out.getvalue(), media_type="text/csv")


@pytest.fixture
def csv_renderer():
    renderers_module.reset_renderer_registry()
    renderer = CsvRenderer()
    get_renderer_registry().register(renderer)
    yield renderer
    renderers_module.reset_renderer_registry()


@pytest.fixture
def no_renderer():
    renderers_module.reset_renderer_registry()
    get_renderer_registry()
    yield
    renderers_module.reset_renderer_registry()


@pytest.fixture
async def seeded(test_session):
    for table in (TABLE, OTHER_TABLE):
        await test_session.execute(
            text(f"CREATE TABLE {table} (id INTEGER, city TEXT, owner TEXT)")
        )
    me = MEMBER_CLAIMS["sub"]
    await test_session.execute(
        text(
            f"INSERT INTO {TABLE} VALUES "
            f"(1, 'Milan', '{me}'), (2, 'London', 'someone-else'), (3, 'Rome', '{me}')"
        )
    )
    await test_session.execute(text(f"INSERT INTO {OTHER_TABLE} VALUES (1, 'Turin', '{me}')"))
    row_filters = {
        "facets": {
            "governance": {
                "rowFilters": [
                    {"handler": "direct_user_match", "args": {"column": "owner"}},
                    {"handler": "allow_all", "binds": "organization"},
                ]
            }
        }
    }
    for dataset_id, table in ((DATASET, TABLE), (OTHER, OTHER_TABLE)):
        test_session.add(
            DatasetEntry(
                dataset_id=dataset_id,
                title=dataset_id,
                backend_type="postgres",
                backend_config={"table": table},
                expose=True,
                access_level="open",
                lineage=row_filters,
                ontology_mapping={"city": "https://example.org/ontology#city"},
            )
        )
    await test_session.commit()
    yield
    for table in (TABLE, OTHER_TABLE):
        await test_session.execute(text(f"DROP TABLE IF EXISTS {table}"))
    await test_session.commit()


async def _query(client, *, params=None, headers=None, sql=SQL):
    return await client.post("/query", json={"sql": sql}, params=params, headers=headers)


# --- the default stays exactly as it was ------------------------------------

DEFAULT_REQUESTS = [
    pytest.param({}, {}, id="no Accept"),
    pytest.param({}, {"accept": "*/*"}, id="*/*"),
    pytest.param({}, {"accept": "application/json"}, id="application/json"),
    pytest.param({}, {"accept": "text/*"}, id="text/* names no renderer"),
    pytest.param({}, {"accept": "application/xml"}, id="unknown media type"),
    pytest.param({}, {"accept": "application/json, text/csv;q=0.5"}, id="JSON preferred"),
    pytest.param({}, {"accept": "text/csv;q=0.5, */*;q=0.5"}, id="tie goes to JSON"),
    pytest.param({"format": "json"}, {"accept": "text/csv"}, id="format=json wins"),
]


# @verifies OR-01
@pytest.mark.parametrize("params,headers", DEFAULT_REQUESTS)
async def test_without_opt_in_the_json_is_byte_identical(
    client, seeded, csv_renderer, params, headers
):
    resp = await _query(client, params=params, headers=headers)
    assert resp.status_code == 200
    assert resp.headers["content-type"] == "application/json"
    assert resp.content == JSON_BODY


# @verifies OR-01
async def test_the_json_is_the_same_with_no_renderer_registered(client, seeded, no_renderer):
    resp = await _query(client)
    assert resp.status_code == 200
    assert resp.headers["content-type"] == "application/json"
    assert resp.content == JSON_BODY


# --- opt in ------------------------------------------------------------------

CSV_BODY = f"id,city,owner\n1,Milan,{MEMBER_CLAIMS['sub']}\n3,Rome,{MEMBER_CLAIMS['sub']}\n"


# @verifies OR-02
# @verifies OR-05
@pytest.mark.parametrize(
    "params,headers",
    [
        pytest.param({"format": "csv"}, {}, id="format=csv"),
        pytest.param({"format": "CSV"}, {}, id="format is case-insensitive"),
        pytest.param({}, {"accept": "text/csv"}, id="Accept: text/csv"),
        pytest.param({}, {"accept": "text/csv; charset=utf-8"}, id="Accept with params"),
        pytest.param({}, {"accept": "text/csv, application/json;q=0.9"}, id="CSV preferred"),
        pytest.param({"format": "csv"}, {"accept": "application/json"}, id="format wins over Accept"),
    ],
)
async def test_a_renderer_is_chosen_on_request(client, seeded, csv_renderer, params, headers):
    resp = await _query(client, params=params, headers=headers)
    assert resp.status_code == 200
    assert resp.headers["content-type"].startswith("text/csv")
    # Only the caller's rows: the renderer runs after the row filter.
    assert resp.text == CSV_BODY
    assert csv_renderer.seen == [DATASET]


# @verifies OR-03
async def test_an_unknown_format_is_a_400(client, seeded, csv_renderer):
    resp = await _query(client, params={"format": "xlsx"})
    assert resp.status_code == 400
    assert "xlsx" in resp.json()["detail"]
    assert "csv" in resp.json()["detail"]


# @verifies OR-03
async def test_an_unknown_format_is_a_400_with_no_renderer_registered(client, seeded, no_renderer):
    resp = await _query(client, params={"format": "csv"})
    assert resp.status_code == 400


# @verifies OR-04
async def test_a_renderer_may_refuse_with_406(client, seeded, csv_renderer):
    join = (
        f"SELECT a.id, b.city FROM {DATASET} a JOIN {OTHER} b ON a.id = b.id"
    )
    resp = await _query(client, params={"format": "csv"}, sql=join)
    assert resp.status_code == 406
    assert resp.json()["detail"] == "CSV renders one dataset at a time"

    # The same join without opt-in is answered as before.
    resp = await _query(client, sql=join)
    assert resp.status_code == 200
    assert resp.headers["content-type"] == "application/json"


# @verifies OR-05
async def test_a_refused_read_never_reaches_the_renderer(client, test_session, csv_renderer):
    test_session.add(
        DatasetEntry(
            dataset_id="ds_render_secret",
            title="secret",
            backend_type="postgres",
            backend_config={"table": "dataset_api.render_secret"},
            expose=True,
            access_level="secret",
        )
    )
    await test_session.commit()
    resp = await _query(
        client, params={"format": "csv"}, sql="SELECT * FROM ds_render_secret"
    )
    assert resp.status_code == 403
    assert csv_renderer.seen == []


# @verifies OR-06
async def test_the_renderer_receives_the_catalogue_entries(client, seeded, no_renderer):
    received: list[dict] = []

    class MappingRenderer:
        name = "mapping"
        media_type = "application/x-mapping"

        async def render(self, result, datasets, request):
            received.extend(d.ontology_mapping for d in datasets)
            return Response(str(result.count), media_type=self.media_type)

    get_renderer_registry().register(MappingRenderer())
    resp = await _query(client, headers={"accept": "application/x-mapping"})
    assert resp.status_code == 200
    assert resp.text == "2"
    assert received == [{"city": "https://example.org/ontology#city"}]


# @verifies OR-05
async def test_the_audit_records_what_the_client_got(client, seeded, csv_renderer, caplog):
    caplog.set_level(logging.INFO, logger="celine.audit")

    def records():
        out = [json.loads(r.getMessage()) for r in caplog.records if r.name == "celine.audit"]
        caplog.clear()
        return out

    resp = await _query(client, params={"format": "csv"})
    assert resp.status_code == 200
    assert [(r["event"], r["outcome"], r["resource"]) for r in records()] == [
        ("access", "allowed", DATASET)
    ]

    join = f"SELECT a.id FROM {DATASET} a JOIN {OTHER} b ON a.id = b.id"
    resp = await _query(client, params={"format": "csv"}, sql=join)
    assert resp.status_code == 406
    assert sorted((r["outcome"], r["reason"], r["resource"]) for r in records()) == [
        ("error", "http 406", DATASET),
        ("error", "http 406", OTHER),
    ]
