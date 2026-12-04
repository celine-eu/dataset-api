# Output renderers

`POST /query` answers JSON (see [query-engine.md](query-engine.md#response-model)). An
output renderer is a plugin that answers the same result in another representation — CSV,
a domain-specific JSON document, a spreadsheet — when, and only when, the client asks for
it.

Renderers are the third plugin group, beside routes (`celine.dataset.routes`) and row-filter
handlers (`celine.dataset.row_filters`).

---

## For clients

| Request | Response |
|---|---|
| no `format`, any `Accept` that names no renderer | the JSON result, unchanged |
| `?format=json` | the JSON result |
| `?format=<name>` of a registered renderer | that renderer's response |
| `Accept: <media type>` of a registered renderer, preferred over JSON | that renderer's response |
| `?format=<name>` nobody registered | `400`, naming the known formats |
| a renderer that cannot represent this result | `406` |

`format` wins over `Accept`. Everything else about the request — the body, the
authorization, the row filters, the dataspace headers — is the same as for JSON.

---

## For plugin authors

### The contract

```python
from typing import Sequence

from fastapi import Request
from fastapi.responses import Response

from celine.dataset.ext import DatasetEntry, DatasetQueryResult, RendererRefused


class CsvRenderer:
    name = "csv"              # selected by ?format=csv (case-insensitive)
    media_type = "text/csv"   # selected by Accept: text/csv

    def render(
        self,
        result: DatasetQueryResult,
        datasets: Sequence[DatasetEntry],
        request: Request,
    ) -> Response:
        if len(datasets) != 1:
            raise RendererRefused("CSV renders one dataset at a time")  # 406
        ...
        return Response(body, media_type="text/csv")
```

- `result` is the page the executor produced: `items`, `offset`, `limit`, `count`,
  `total`, exactly what the JSON response would have carried.
- `datasets` are the catalogue entries (`DatasetEntry`) the statement read, once each,
  ordered by `dataset_id`. Their catalogue metadata — `ontology_mapping`, `ontology_path`,
  `tags`, `license_uri`, … — is at hand without another lookup.
- `request` is the incoming request, for headers or query parameters of the renderer's
  own.
- `render` may be a plain or an `async` method. It must return a Starlette/FastAPI
  `Response`; anything else is a server error.
- `celine.dataset.ext.Renderer` is the `Protocol`; a renderer need not inherit from it.

### Registering it

In the plugin's `pyproject.toml`:

```toml
[project.entry-points."celine.dataset.renderers"]
csv = "example_plugin.renderers:CsvRenderer"
```

The entry point may name a class, instantiated with no arguments, or an instance. The
renderers are loaded the first time a request needs the registry; one that fails to load
is logged and skipped, as for the other two groups.

A plugin route that wants the same representations calls the same registry:

```python
from celine.dataset.ext import get_renderer_registry

renderer = get_renderer_registry().select(request, request.query_params.get("format"))
```

`RendererRegistry.register()` is also available for code that registers at import time.

---

## Clauses

### OR-01 — Without opt-in, the response is today's JSON, byte for byte

A request with no `format` and no `Accept` naming a registered renderer's media type gets
the JSON result exactly as before renderers existed: the same body, status and
`Content-Type`. That includes no `Accept`, `*/*`, `text/*`, a media type nobody
registered (no new `406`), and an `Accept` that prefers `application/json` or ties it.
`?format=json` is the JSON result too.

### OR-02 — A renderer is chosen by `format`, or by an explicit `Accept`

`?format=<name>` selects the renderer of that name. Otherwise a renderer is selected when
`Accept` names its media type **explicitly** (parameters such as `charset` are ignored)
with a q-value strictly above the best one `application/json` gets. Wildcards count
towards JSON and never towards a renderer. `format` wins over `Accept`.

### OR-03 — An unknown `format` is a `400`

…checked before the query runs, so the request reads nothing. The message lists the
known formats.

### OR-04 — A renderer may refuse a result with `406`

A renderer that cannot represent a result — a join it has no mapping for, say — raises
`RendererRefused` (or any `HTTPException(406, …)`). The same request without opt-in is
answered as JSON.

### OR-05 — A renderer runs after row filters and consent, and inside the audit

The renderer receives the result after the executor has enforced governance, both
row-policy layers and, on the dataspace path, the connector's decision. It cannot widen
access and adds no read path: a refused request never reaches it.

The read audit record is written after the renderer: a rendered read is `access /
allowed`; a renderer's `406` is `access / error, http 406` for each dataset read.

On the dataspace path the disclosure is reported to ds inside the executor, before the
renderer runs. A renderer that then refuses leaves ds with a disclosure record for a
response that was not sent: it over-records, never under-records.

### OR-06 — A renderer sees the catalogue entries the statement read

`datasets` are the `DatasetEntry` objects governance checked for this request, not a
second lookup.

### OR-07 — The built-in JSON cannot be claimed, and each name and media type is registered once

`json` and `application/json` are reserved: registering either is an error, so a client
asking for JSON always gets the service's own body. A second renderer with a name or a
media type already registered is an error.

---

## Scope

Only `POST /query` negotiates. `POST /dps/public/query` and the catalogue's conformance
sample answer JSON as before; a plugin route opts in by calling `get_renderer_registry()`.

Code: `src/celine/dataset/api/dataset_query/renderers.py`; the route,
`src/celine/dataset/routes/query.py`.
