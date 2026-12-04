# dataset/catalogue/schema.py
from __future__ import annotations
from typing import Optional, Dict, Any, List
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    SerializationInfo,
    SerializerFunctionWrapHandler,
    field_validator,
    model_serializer,
    model_validator,
)


class BackendConfig(BaseModel):
    """Backend configuration block for dataset storage."""

    table: Optional[str] = None
    path: Optional[str] = None
    format: Optional[str] = None
    public_url: Optional[str] = None
    size_bytes: Optional[int] = None

    # FIWARE / QuantumLeap fields (used when backend_type is quantumleap or context_broker)
    base_url: Optional[str] = None
    fiware_service: Optional[str] = None
    fiware_service_path: Optional[str] = None
    entity_type: Optional[str] = None

    # Settings a backend plugin reads for itself. The service stores and returns
    # them and never interprets them.
    options: Optional[Dict[str, Any]] = None

    @model_serializer(mode="wrap")
    def _omit_unset_options(
        self, handler: SerializerFunctionWrapHandler, info: SerializationInfo
    ):
        # No return annotation: it keeps the model's own serialization schema.
        # The import CLI sends, and `POST /admin/catalogue` stores, a full
        # `model_dump()`. Without this every entry would gain `"options": null`;
        # with it an entry that states no options dumps, travels and is stored
        # exactly as before the field existed.
        data = handler(self)
        if isinstance(data, dict) and data.get("options") is None:
            data.pop("options", None)
        return data


class ContactPoint(BaseModel):
    fn: Optional[str] = None
    email: Optional[str] = None


class TemporalCoverage(BaseModel):
    start: Optional[str] = None
    end: Optional[str] = None


class Tags(BaseModel):
    keywords: Optional[List[str]] = None
    themes: Optional[List[str]] = None
    accrualPeriodicity: Optional[str] = None
    accessRights: Optional[str] = None
    temporal: Optional[TemporalCoverage] = None
    contactPoint: Optional[ContactPoint] = None
    identifier: Optional[str] = None
    conformsTo: Optional[str] = None


class Lineage(BaseModel):
    namespace: Optional[str] = None
    name: Optional[str] = None
    sourceName: Optional[str] = None
    createdAt: Optional[str] = None
    updatedAt: Optional[str] = None
    lastModifiedAt: Optional[str] = None
    lastLifecycleState: Optional[str] = None
    tags: Optional[List[str]] = None
    facets: Optional[Dict[str, Any]] = None

    @field_validator("namespace")
    def namespace_not_empty(cls, v):
        return v or "default"

    model_config = ConfigDict(extra="allow")


class DatasetEntryModel(BaseModel):
    dataset_id: str
    title: str
    description: Optional[str] = None

    backend_type: str
    backend_config: BackendConfig = Field(default_factory=BackendConfig)

    expose: bool = False
    # Absent in an older export, and the default must stay False: an import that
    # omits the field withholds the dataspace offer rather than granting it.
    dataspace_expose: bool = False
    ontology_path: Optional[str] = None
    ontology_mapping: Optional[dict] = None
    schema_override_path: Optional[str] = None

    tags: Optional[Tags] = None
    lineage: Optional[Lineage] = None

    publisher_uri: Optional[str] = None
    rights_holder_uri: Optional[str] = None
    license_uri: Optional[str] = None

    landing_page: Optional[str] = None
    language_uris: Optional[List[str]] = None
    spatial_uris: Optional[List[str]] = None

    access_level: Optional[str] = None  # open | internal | restricted | secret

    @field_validator("access_level")
    def check_access_level(cls, v):
        # Refused here, at import, rather than discovered by the first query: an
        # unreadable level makes the dataset unavailable to everyone.
        if v is None:
            return v
        from celine.dataset.security.disclosure import ACCESS_LEVELS

        level = v.lower()
        if level not in ACCESS_LEVELS:
            raise ValueError(
                f"access_level must be one of {sorted(ACCESS_LEVELS)}, got '{v}'"
            )
        return level

    @model_validator(mode="after")
    def check_row_filter_binds(self):
        """A row filter's `binds` must be readable and agree with its handler (GS-08).

        Refused at import, naming the dataset and the filter: a wrong `binds` is
        a statement about whether the rows are people's, and ds gates consent on
        it. A built-in handler knows what it binds; a handler from another
        package is checked for a readable value only.
        """
        from celine.dataset.api.dataset_query.row_filters.handlers import HANDLER_BINDS
        from celine.governance import LAYER_HANDLERS, row_filter_binds

        facets = (self.lineage.facets if self.lineage else None) or {}
        governance = facets.get("governance") or {}
        filters = governance.get("rowFilters")
        if filters is None:
            filters = governance.get("row_filters")
        # GS-11: a declaration that cannot be read is refused here, not read as
        # none at query time.
        if filters is not None and not isinstance(filters, list):
            raise ValueError(
                f"{self.dataset_id}: rowFilters is a {type(filters).__name__}, not a list"
            )
        for index, spec in enumerate(filters or []):
            if not isinstance(spec, dict):
                raise ValueError(
                    f"{self.dataset_id}: rowFilters[{index}] is a "
                    f"{type(spec).__name__}, not a mapping"
                )
            handler = spec.get("handler")
            if not isinstance(handler, str) or not handler:
                raise ValueError(f"{self.dataset_id}: rowFilters[{index}] names no handler")
            if spec.get("args") is not None and not isinstance(spec.get("args"), dict):
                raise ValueError(
                    f"{self.dataset_id}: rowFilters[{index}] ({handler}) args is not a mapping"
                )
            if handler in LAYER_HANDLERS and spec.get("binds") is None:
                # GS-10: the layer verdict decides a whole layer; only `binds`
                # says which.
                raise ValueError(
                    f"{self.dataset_id}: rowFilters[{index}] ({handler}) must state "
                    "binds: person or organization"
                )
            try:
                declared = row_filter_binds(spec)
            except ValueError as exc:
                raise ValueError(
                    f"{self.dataset_id}: rowFilters[{index}] ({handler}): {exc}"
                ) from exc
            expected = HANDLER_BINDS.get(handler)
            if expected is not None and declared != expected:
                raise ValueError(
                    f"{self.dataset_id}: rowFilters[{index}] ({handler}) declares "
                    f"binds: {declared}, but {handler} binds {expected} — set "
                    f"`binds: {expected}`"
                )
        return self

    @field_validator("backend_type")
    def check_backend_type(cls, v):
        allowed = {"postgres", "s3", "fs", "quantumleap", "context_broker"}
        if v not in allowed:
            raise ValueError(f"backend_type must be one of {allowed}, got '{v}'")
        return v


class CatalogueImportModel(BaseModel):
    """Full catalogue import: list of datasets."""

    datasets: List[DatasetEntryModel]
