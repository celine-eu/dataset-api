"""Output renderers: other representations of a query result, on request only.

A renderer turns the result of `POST /query` into a representation other than the
built-in JSON. Renderers come from the `celine.dataset.renderers` entry-point group,
or are registered directly with `get_renderer_registry().register(...)`.

A renderer is chosen only when the client asks for it — `?format=<name>`, or an
`Accept` header naming its media type explicitly. Everything else, including a
missing `Accept`, a wildcard and a media type nobody registered, gets the built-in
JSON exactly as before. The renderer runs after the executor has applied row
filters and consent, so it sees only rows the caller may read; it adds no read path.
"""
from __future__ import annotations

import inspect
import logging
from dataclasses import dataclass, field
from importlib.metadata import entry_points
from typing import Any, Awaitable, Optional, Protocol, Sequence, Union, runtime_checkable

from fastapi import HTTPException, Request
from fastapi.responses import Response

from celine.dataset.core.negotiation import accept_quality
from celine.dataset.db.models.dataset_entry import DatasetEntry
from celine.dataset.schemas.dataset_query import DatasetQueryResult

logger = logging.getLogger(__name__)

ENTRY_POINT_GROUP = "celine.dataset.renderers"

#: The built-in representation. Neither may be registered by a plugin, so a
#: client asking for JSON always gets the service's own body.
JSON_FORMAT = "json"
JSON_MEDIA_TYPE = "application/json"

#: What counts as asking for the built-in JSON when weighing `Accept`.
_JSON_MEDIA_TYPES = (JSON_MEDIA_TYPE,)


@runtime_checkable
class Renderer(Protocol):
    """Renderer contract.

    - `name`: the value of `?format=` that selects it (`csv`). Case-insensitive.
    - `media_type`: the media type an `Accept` header names to select it
      (`text/csv`). Parameters (`; charset=…`) are ignored when matching.
    - `render(result, datasets, request)`: returns the `Response` sent to the
      client. `result` is the page the executor produced — after row filters,
      consent and pagination — and `datasets` the `DatasetEntry`s the statement
      read, once each and ordered by `dataset_id`, so catalogue metadata such as
      `ontology_mapping` is at hand. May be a coroutine function.

    A renderer that cannot represent a result (a join it has no mapping for, say)
    raises `HTTPException(406, ...)`; `RendererRefused` does that for it.
    """

    name: str
    media_type: str

    def render(
        self,
        result: DatasetQueryResult,
        datasets: Sequence[DatasetEntry],
        request: Request,
    ) -> Union[Response, Awaitable[Response]]: ...


class RendererRefused(HTTPException):
    """A renderer cannot represent this result: `406 Not Acceptable`."""

    def __init__(
        self, detail: str = "The result cannot be represented in the requested format"
    ) -> None:
        super().__init__(status_code=406, detail=detail)


def _base_media_type(value: str) -> str:
    return value.split(";", 1)[0].strip().lower()


@dataclass
class RendererRegistry:
    """The registered renderers, by name and by media type."""

    renderers: dict[str, Renderer] = field(default_factory=dict)

    def register(self, renderer: Renderer) -> None:
        name = (getattr(renderer, "name", None) or "").strip().lower()
        media_type = _base_media_type(getattr(renderer, "media_type", None) or "")
        if not name or not media_type or not callable(getattr(renderer, "render", None)):
            raise ValueError("A renderer needs a name, a media_type and a render()")
        if name == JSON_FORMAT or media_type == JSON_MEDIA_TYPE:
            raise ValueError(
                f"Renderer {name!r}: 'json' and 'application/json' are the built-in representation"
            )
        if name in self.renderers:
            raise ValueError(f"Duplicate renderer name: {name}")
        if self.by_media_type(media_type) is not None:
            raise ValueError(f"Duplicate renderer media type: {media_type}")
        self.renderers[name] = renderer

    def unregister(self, name: str) -> None:
        self.renderers.pop(name.strip().lower(), None)

    def get(self, name: str) -> Optional[Renderer]:
        return self.renderers.get(name.strip().lower())

    def by_media_type(self, media_type: str) -> Optional[Renderer]:
        wanted = _base_media_type(media_type)
        for renderer in self.renderers.values():
            if _base_media_type(renderer.media_type) == wanted:
                return renderer
        return None

    def names(self) -> list[str]:
        return sorted(self.renderers)

    def select(
        self, request: Request, output_format: Optional[str] = None
    ) -> Optional[Renderer]:
        """The renderer this request asks for, or `None` for the built-in JSON.

        `output_format` (the `?format=` value) wins over `Accept`. `json` is the
        built-in JSON; any other
        unregistered value is a `400`. Without `format`, a renderer is chosen only
        when `Accept` names its media type explicitly, with a q-value strictly above
        the best one JSON gets — wildcards count for JSON, never for a renderer. An
        `Accept` naming nothing registered is not an error: it gets JSON.
        """
        if output_format is not None:
            wanted = output_format.strip().lower()
            if wanted == JSON_FORMAT:
                return None
            renderer = self.get(wanted)
            if renderer is None:
                known = ", ".join([JSON_FORMAT, *self.names()])
                raise HTTPException(
                    400, f"Unknown format {output_format!r}; known formats: {known}"
                )
            return renderer

        if not self.renderers or "accept" not in request.headers:
            return None

        best: Optional[Renderer] = None
        best_q = 0.0
        for media_type, quality in _explicit_accept(request.headers["accept"]):
            renderer = self.by_media_type(media_type)
            if renderer is not None and quality > best_q:
                best, best_q = renderer, quality
        if best is None or best_q <= accept_quality(request, _JSON_MEDIA_TYPES):
            return None
        return best


def _explicit_accept(header: str) -> list[tuple[str, float]]:
    """The concrete media types an `Accept` header names, with their q-values."""
    out: list[tuple[str, float]] = []
    for part in header.split(","):
        token, _, params = part.strip().partition(";")
        token = token.strip().lower()
        if not token or token.endswith("/*"):
            continue
        quality = 1.0
        for param in params.split(";"):
            key, _, value = param.partition("=")
            if key.strip().lower() == "q":
                try:
                    quality = float(value.strip())
                except ValueError:
                    quality = 0.0
        out.append((token, quality))
    return out


async def render_result(
    renderer: Renderer,
    result: DatasetQueryResult,
    datasets: Sequence[DatasetEntry],
    request: Request,
) -> Response:
    """Call a renderer, sync or async, and check it returned a `Response`."""
    response: Any = renderer.render(result, datasets, request)
    if inspect.isawaitable(response):
        response = await response
    if not isinstance(response, Response):
        raise TypeError(
            f"Renderer {renderer.name!r} returned {type(response).__name__}, not a Response"
        )
    return response


_registry: RendererRegistry | None = None


def get_renderer_registry() -> RendererRegistry:
    """The process-wide registry, with the entry-point renderers loaded on first use."""
    global _registry
    if _registry is not None:
        return _registry

    reg = RendererRegistry()
    # Assigned before loading, as for row filters, so a plugin module may call
    # get_renderer_registry() while it is being imported.
    _registry = reg

    for ep in entry_points(group=ENTRY_POINT_GROUP):
        try:
            loaded = ep.load()
            reg.register(loaded() if inspect.isclass(loaded) else loaded)
            logger.info("Loaded entry-point renderer: %s", ep.name)
        except Exception:
            logger.exception("Failed to load entry-point renderer: %s", ep.name)

    return reg


def reset_renderer_registry() -> None:
    """Forget the registry; the next `get_renderer_registry()` reloads it. For tests."""
    global _registry
    _registry = None
