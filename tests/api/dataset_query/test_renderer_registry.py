"""The renderer registry: what it accepts, and how plugins reach it (OR-07)."""
from __future__ import annotations

from types import SimpleNamespace

import pytest
from fastapi.responses import Response
from starlette.requests import Request

from celine.dataset.api.dataset_query import renderers as renderers_module
from celine.dataset.api.dataset_query.renderers import (
    ENTRY_POINT_GROUP,
    RendererRegistry,
    get_renderer_registry,
    render_result,
)
from celine.dataset.schemas.dataset_query import DatasetQueryResult


class Csv:
    name = "csv"
    media_type = "text/csv; charset=utf-8"

    def render(self, result, datasets, request):
        return Response("x", media_type="text/csv")


def _renderer(name, media_type, render=None):
    return SimpleNamespace(
        name=name,
        media_type=media_type,
        render=render or (lambda result, datasets, request: Response("")),
    )


def _request(accept: str | None = None) -> Request:
    headers = [] if accept is None else [(b"accept", accept.encode())]
    return Request({"type": "http", "headers": headers, "query_string": b""})


@pytest.fixture(autouse=True)
def fresh_registry():
    renderers_module.reset_renderer_registry()
    yield
    renderers_module.reset_renderer_registry()


# @verifies OR-07
@pytest.mark.parametrize(
    "name,media_type",
    [("json", "text/x-other"), ("other", "application/json"), ("JSON", "application/json; charset=utf-8")],
)
def test_the_built_in_json_cannot_be_claimed(name, media_type):
    with pytest.raises(ValueError, match="built-in"):
        RendererRegistry().register(_renderer(name, media_type))


# @verifies OR-07
def test_a_name_or_media_type_is_registered_once():
    reg = RendererRegistry()
    reg.register(Csv())
    with pytest.raises(ValueError, match="name"):
        reg.register(_renderer("csv", "text/x-other"))
    with pytest.raises(ValueError, match="media type"):
        reg.register(_renderer("csv2", "TEXT/CSV"))


# @verifies OR-07
@pytest.mark.parametrize(
    "renderer",
    [_renderer("", "text/csv"), _renderer("csv", ""), SimpleNamespace(name="csv", media_type="text/csv")],
)
def test_an_incomplete_renderer_is_refused(renderer):
    with pytest.raises(ValueError):
        RendererRegistry().register(renderer)


# @verifies OR-07
def test_entry_points_are_loaded_once_and_a_broken_one_is_skipped(monkeypatch):
    class Broken:
        name = "broken"

        def load(self):
            raise ImportError("missing dependency")

    class Good:
        name = "csv"

        def load(self):
            return Csv  # a class: instantiated with no arguments

    class Instance:
        name = "geo"

        def load(self):
            return _renderer("geojson", "application/geo+json")

    calls = []

    def fake_entry_points(*, group):
        calls.append(group)
        return [Broken(), Good(), Instance()]

    monkeypatch.setattr(renderers_module, "entry_points", fake_entry_points)
    reg = get_renderer_registry()
    assert reg.names() == ["csv", "geojson"]
    assert get_renderer_registry() is reg
    assert calls == [ENTRY_POINT_GROUP]


def test_select_reads_only_explicit_media_types():
    reg = RendererRegistry()
    reg.register(Csv())
    assert reg.select(_request()) is None
    assert reg.select(_request("text/*")) is None
    assert reg.select(_request("text/csv;q=0")) is None
    assert reg.select(_request("text/csv;q=0.2, application/*;q=0.1")).name == "csv"


async def test_render_result_awaits_and_checks_the_response():
    result = DatasetQueryResult(items=[], offset=0, limit=100, count=0)

    async def async_render(result, datasets, request):
        return Response("async")

    resp = await render_result(_renderer("a", "text/a", async_render), result, [], _request())
    assert resp.body == b"async"

    with pytest.raises(TypeError, match="not a Response"):
        await render_result(
            _renderer("b", "text/b", lambda *_: "not a response"), result, [], _request()
        )
