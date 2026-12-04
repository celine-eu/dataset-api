"""The public helpers `celine.dataset.ext` gives a plugin route.

A plugin route applies the host's row policy and calls the dataspace connector.
It used to import private names for that; these pin the public ones, and that the
private names still resolve (no breaking change for a plugin not yet migrated).
"""
from __future__ import annotations

from types import SimpleNamespace

import pytest
from fastapi import HTTPException

import celine.dataset.ext as ext
from celine.dataset.api.dataset_query import executor as executor_mod
from celine.dataset.core.config import get_settings
from celine.dataset.db.models.dataset_entry import DatasetEntry
from celine.dataset.security import edr as edr_mod

TABLE = "grid.lines"
PROVIDER_A = "did:web:provider-a.example.org"
PROVIDER_B = "did:web:provider-b.example.org"
CONNECTOR_A = "http://connector-a.example.org:30001"
CONNECTOR_B = "http://connector-b.example.org:30001"

PERSON_ALL = {"handler": "allow_all", "binds": "person"}
ORG_ALL = {"handler": "allow_all", "binds": "organization"}
PERSON_DENY = {"handler": "deny_all", "binds": "person"}


def _entry(row_filters=None, *, access_level: str = "internal") -> DatasetEntry:
    governance = {} if row_filters is None else {"rowFilters": row_filters}
    return DatasetEntry(
        dataset_id="grid_lines",
        title="grid_lines",
        backend_type="postgres",
        backend_config={"table": TABLE},
        expose=True,
        access_level=access_level,
        lineage={"facets": {"governance": governance}},
    )


@pytest.fixture()
def default(monkeypatch):
    def _set(value: str) -> None:
        monkeypatch.setattr(executor_mod.get_settings(), "row_filters_default", value)

    return _set


def test_the_helpers_are_public_names_of_ext() -> None:
    for name in (
        "check_row_policy",
        "Refused",
        "connector_base_url",
        "connector_service_headers",
    ):
        assert name in ext.__all__
        assert getattr(ext, name) is not None


def test_the_private_names_still_resolve() -> None:
    assert callable(executor_mod._check_row_policy)
    assert callable(edr_mod._connector_base)
    assert callable(edr_mod._service_headers)


# ---------------------------------------------------------------------------
# check_row_policy
# ---------------------------------------------------------------------------


def test_layers_are_read_from_the_entry_and_returned(default) -> None:
    default("deny")
    layers = ext.check_row_policy(_entry([PERSON_ALL, ORG_ALL]))
    assert layers == {"person": [PERSON_ALL], "organization": [ORG_ALL]}


def test_deny_all_refuses(default) -> None:
    default("allow")
    with pytest.raises(ext.Refused) as exc:
        ext.check_row_policy(_entry([PERSON_DENY, ORG_ALL]), TABLE)
    assert exc.value.status_code == 403
    assert exc.value.reason == "row_policy_denied"
    assert TABLE in exc.value.detail


def test_an_undeclared_layer_follows_the_default(default) -> None:
    default("deny")
    with pytest.raises(ext.Refused) as exc:
        ext.check_row_policy(_entry([PERSON_ALL]))
    assert exc.value.reason == "row_policy_undeclared"
    # Without `ref_table` the refusal names the dataset id.
    assert "grid_lines" in exc.value.detail

    default("allow")
    audit = SimpleNamespace(reasons={})
    ext.check_row_policy(_entry([PERSON_ALL]), audit=audit)
    assert audit.reasons == {"grid_lines": "row_policy_undeclared"}


def test_an_open_dataset_admits_an_undeclared_layer(default) -> None:
    default("deny")
    assert ext.check_row_policy(_entry(access_level="open")) == {
        "person": [],
        "organization": [],
    }


def test_an_unreadable_declaration_is_refused_not_read_as_none(default) -> None:
    default("allow")
    with pytest.raises(ext.Refused) as exc:
        ext.check_row_policy(_entry({"handler": "allow_all"}))  # not a list
    assert exc.value.status_code == 403
    assert exc.value.reason == "row_filter_unenforceable"


def test_given_layers_are_checked_as_given(default) -> None:
    """The private signature's positional order still works."""
    default("deny")
    layers = {"person": [PERSON_ALL], "organization": [ORG_ALL]}
    # The entry declares nothing; the layers passed in decide.
    assert ext.check_row_policy(_entry([]), TABLE, layers, None) is layers


# ---------------------------------------------------------------------------
# connector_base_url / connector_service_headers
# ---------------------------------------------------------------------------


def test_connector_base_url_without_a_map(monkeypatch) -> None:
    settings = get_settings()
    monkeypatch.setattr(settings, "connector_internal_url", CONNECTOR_A + "/")
    monkeypatch.setattr(settings, "connector_internal_urls", {})
    assert ext.connector_base_url() == CONNECTOR_A
    assert ext.connector_base_url(PROVIDER_B) == CONNECTOR_A


def test_connector_base_url_with_a_map(monkeypatch) -> None:
    settings = get_settings()
    monkeypatch.setattr(settings, "connector_internal_url", CONNECTOR_A)
    monkeypatch.setattr(
        settings,
        "connector_internal_urls",
        {PROVIDER_A: CONNECTOR_A, PROVIDER_B: CONNECTOR_B},
    )
    assert ext.connector_base_url(PROVIDER_B) == CONNECTOR_B
    with pytest.raises(HTTPException) as exc:
        ext.connector_base_url("did:web:stranger.example.org")
    assert exc.value.status_code == 401


def test_connector_base_url_without_a_connector_is_503(monkeypatch) -> None:
    settings = get_settings()
    monkeypatch.setattr(settings, "connector_internal_url", None)
    monkeypatch.setattr(settings, "connector_internal_urls", {})
    with pytest.raises(HTTPException) as exc:
        ext.connector_base_url()
    assert exc.value.status_code == 503


async def test_connector_service_headers_carry_the_service_token(monkeypatch) -> None:
    import celine.sdk.auth as sdk_auth

    settings = get_settings()
    monkeypatch.setattr(
        settings,
        "oidc",
        SimpleNamespace(
            base_url="https://auth.example.org/realms/example",
            client_id="svc-example",
            client_secret="not-a-secret",
        ),
    )

    class _Provider:
        def __init__(self, **kwargs) -> None:
            assert kwargs["client_id"] == "svc-example"

        async def get_token(self):
            return SimpleNamespace(access_token="tok-123")

    monkeypatch.setattr(sdk_auth, "OidcClientCredentialsProvider", _Provider)
    assert await ext.connector_service_headers() == {"Authorization": "Bearer tok-123"}


async def test_connector_service_headers_are_empty_without_a_client(monkeypatch) -> None:
    monkeypatch.setattr(get_settings(), "oidc", SimpleNamespace(client_id=None))
    assert await ext.connector_service_headers() == {}
