"""Shared request and error contracts for HelixDB Python clients."""

from __future__ import annotations

import json
from dataclasses import dataclass
from enum import Enum
from typing import Any, Mapping
from urllib.parse import urljoin, urlparse

from .dsl import QueryRequest

DEFAULT_URL = "http://localhost:6969"
QUERY_PATH = "/v2/query"
DATABASE_ID_HEADER = "x-helix-database-id"


class StatementRoute(Enum):
    """One Cypher or SQL operation: its HTTP path and the matching embedded binding.

    >>> StatementRoute.SQL_EXPLAIN.path, StatementRoute.SQL_EXPLAIN.native_method
    ('/v2/sql/explain', 'explain_sql_json')
    """

    CYPHER_EXECUTE = (
        "/v2/cypher",
        "cypher_json",
        "rebuild native bindings with Cypher support",
        False,
    )
    CYPHER_EXPLAIN = (
        "/v2/cypher/explain",
        "explain_cypher_json",
        "rebuild native bindings with Cypher explain support",
        True,
    )
    SQL_EXECUTE = ("/v2/sql", "sql_json", "rebuild native bindings with SQL support", False)
    SQL_EXPLAIN = (
        "/v2/sql/explain",
        "explain_sql_json",
        "rebuild native bindings with SQL support",
        True,
    )

    def __init__(self, path: str, native_method: str, unavailable: str, explains: bool) -> None:
        self.path = path
        self.native_method = native_method
        self.unavailable = unavailable
        self.explains = explains

    def decode(self, status: int, response_body: bytes) -> Any:
        """Decode a successful server response for this operation.

        A successful warm request is answered with 204 No Content: execution
        then yields an empty rectangular result and explain yields ``None``.

        >>> StatementRoute.SQL_EXECUTE.decode(204, b"")
        {'columns': [], 'rows': []}
        >>> StatementRoute.CYPHER_EXPLAIN.decode(204, b"") is None
        True
        >>> StatementRoute.SQL_EXPLAIN.decode(200, b'{"plan": {}}')
        {'plan': {}}
        """

        if status == 204:
            return None if self.explains else {"columns": [], "rows": []}
        return decode_response(response_body)


def _encode_statement(body: dict[str, Any]) -> bytes:
    try:
        return json.dumps(body, allow_nan=False).encode("utf-8")
    except (ValueError, TypeError) as exc:
        raise HelixError.serialization(str(exc), cause=exc) from exc


def serialize_cypher(
    query: str, parameters: dict[str, Any] | None, query_name: str | None
) -> bytes:
    """Serialize the additive Cypher request; lossless envelopes remain explicit."""
    if not isinstance(query, str):
        raise HelixError.invalid_request("Cypher query must be a string")
    if parameters is not None and not isinstance(parameters, dict):
        raise HelixError.invalid_request("Cypher parameters must be a dictionary")
    if query_name is not None and not isinstance(query_name, str):
        raise HelixError.invalid_request("Cypher query_name must be a string")
    return _encode_statement(
        {
            "query": query,
            "parameters": {} if parameters is None else parameters,
            "query_name": query_name,
        }
    )


def serialize_sql(
    query: str,
    parameters: list[Any] | tuple[Any, ...] | dict[str, Any] | None,
    mappings: Mapping[str, Mapping[str, str]] | None,
    query_name: str | None,
) -> bytes:
    """Serialize a SQL request. A list or tuple binds each ``?`` in order; a
    dictionary binds named placeholders. ``mappings`` may hold ``tables`` and
    ``join_columns``, each a dictionary of names.

    >>> body = json.loads(serialize_sql("SELECT ?", (1,), {"tables": {"people": "Person"}}, None))
    >>> body["parameters"], body["mappings"]
    ([1], {'tables': {'people': 'Person'}})
    """
    if not isinstance(query, str):
        raise HelixError.invalid_request("SQL query must be a string")
    if parameters is not None and not isinstance(parameters, (list, tuple, dict)):
        raise HelixError.invalid_request("SQL parameters must be a list or a dictionary")
    if mappings is not None and not isinstance(mappings, Mapping):
        raise HelixError.invalid_request("SQL mappings must be a dictionary")
    if query_name is not None and not isinstance(query_name, str):
        raise HelixError.invalid_request("SQL query_name must be a string")
    return _encode_statement(
        {
            "query": query,
            "parameters": [] if parameters is None else parameters,
            "query_name": query_name,
            "mappings": {} if mappings is None else dict(mappings),
        }
    )


class HelixError(Exception):
    """Error raised by the HelixDB clients."""

    def __init__(
        self,
        kind: str,
        message: str,
        *,
        details: str | None = None,
        code: str | None = None,
        status_code: int | None = None,
        retryable: bool | None = None,
        cause: BaseException | None = None,
    ) -> None:
        super().__init__(message)
        self.server_details: Any = None
        self.kind = kind
        self.details = details
        self.code = code
        self.status_code = status_code
        self.retryable = retryable
        self.__cause__ = cause

    def __reduce__(self) -> tuple[Any, ...]:
        return type(self), (self.kind, *self.args), self.__dict__

    @classmethod
    def network(cls, message: str, *, cause: BaseException | None = None) -> "HelixError":
        return cls(
            "Network",
            f"error communicating with server: {message}",
            details=message,
            cause=cause,
        )

    @classmethod
    def remote(
        cls,
        details: str,
        *,
        code: str | None = None,
        status_code: int | None = None,
        retryable: bool | None = None,
    ) -> "HelixError":
        return cls(
            "Remote",
            f"got error from server: {details}",
            details=details,
            code=code,
            status_code=status_code,
            retryable=retryable,
        )

    def is_retryable(self) -> bool:
        """Return true when the failure is explicitly retryable.

        Remote failures are retryable only when the server says so. Embedded
        ``index_backpressure`` failures are retryable because the whole request
        was rejected without effect: a write before commit, or a strong search.
        """

        if self.kind == "Embedded":
            return self.is_index_backpressure()
        return self.kind == "Remote" and self.retryable is True

    def is_index_backpressure(self) -> bool:
        """Return whether asynchronous vector/text index work rejected the request.

        Either a write was rejected before commit because the index backlog is
        full, or a strong search's answer lies behind more than 800 unpublished
        changes; eventual searches are never rejected this way. The whole
        request was rejected (HTTP 429, gRPC resource-exhausted); retry it
        unchanged after a backoff.
        """

        return self.kind in ("Remote", "Embedded") and self.code == "index_backpressure"

    @classmethod
    def serialization(cls, message: str, *, cause: BaseException | None = None) -> "HelixError":
        return cls(
            "Serialization",
            f"error serializing data: {message}",
            details=message,
            cause=cause,
        )

    @classmethod
    def invalid_url(cls, message: str, *, cause: BaseException | None = None) -> "HelixError":
        return cls("InvalidUrl", f"invalid url: {message}", details=message, cause=cause)

    @classmethod
    def invalid_request(cls, message: str) -> "HelixError":
        return cls(
            "InvalidRequest",
            f"invalid request: {message}",
            details=message,
            code="invalid_request",
        )

    @classmethod
    def embedded_unavailable(
        cls, message: str, *, cause: BaseException | None = None
    ) -> "HelixError":
        return cls(
            "EmbeddedUnavailable",
            f"embedded bindings unavailable: {message}",
            details=message,
            cause=cause,
        )

    @classmethod
    def embedded(
        cls,
        message: str,
        *,
        code: str | None = None,
        cause: BaseException | None = None,
    ) -> "HelixError":
        return cls(
            "Embedded",
            f"embedded HelixDB error: {message}",
            details=message,
            code=code,
            cause=cause,
        )

    @classmethod
    def from_embedded(cls, cause: BaseException) -> "HelixError":
        """Preserve the explicit UniFFI ``error``/``msg`` pair when available."""

        code = getattr(cause, "error", None)
        message = getattr(cause, "msg", None)
        return cls.embedded(
            message if isinstance(message, str) else str(cause),
            code=code if isinstance(code, str) else None,
            cause=cause,
        )


@dataclass(frozen=True)
class PreparedRequest:
    """Immutable wire request shared by synchronous and asynchronous transports."""

    url: str
    headers: tuple[tuple[str, str], ...]
    body: bytes

    def header_map(self) -> dict[str, str]:
        """Return a transport-owned mutable header map."""

        return dict(self.headers)


@dataclass(frozen=True)
class ExecuteOptions:
    """Validated server routing options for one query."""

    writer_only: bool = False
    warm_only: bool = False
    await_durability: bool | None = None

    def apply(self, headers: Mapping[str, str]) -> dict[str, str]:
        """Add configured routing headers to a copy of ``headers``."""

        prepared = dict(headers)
        if self.writer_only:
            prepared["x-helix-require-writer"] = "true"
        if self.warm_only:
            prepared["x-helix-warm"] = "true"
        if self.await_durability is not None:
            prepared["x-helix-await-durable"] = "true" if self.await_durability else "false"
        return prepared


def validate_base_url(url: str | None) -> str:
    """Validate and return a server base URL using the synchronous contract."""

    base_url = url or DEFAULT_URL
    try:
        parsed = urlparse(base_url)
        hostname = parsed.hostname
        parsed.port
    except ValueError as exc:
        raise HelixError.invalid_url(str(exc), cause=exc) from exc
    if (
        parsed.scheme not in {"http", "https"}
        or hostname is None
        or any(character.isspace() for character in base_url)
    ):
        raise HelixError.invalid_url("missing scheme or host")
    return base_url


def prepare_request(
    base_url: str,
    api_key: str | None,
    headers: Mapping[str, str],
    query: QueryRequest,
    database_id: str | None = None,
) -> PreparedRequest:
    """Serialize a query and resolve the common HelixDB HTTP request."""

    return _prepare(base_url, QUERY_PATH, api_key, database_id, headers, serialize_query(query))


def prepare_statement_request(
    base_url: str,
    api_key: str | None,
    database_id: str | None,
    route: StatementRoute,
    body: bytes,
    options: ExecuteOptions,
) -> PreparedRequest:
    """Resolve one serialized Cypher or SQL body into its server request.

    Execute and explain share the body, routing options, and client headers;
    only the path differs.

    >>> prepared = prepare_statement_request(
    ...     "http://localhost:6969/base",
    ...     "key",
    ...     "db-1",
    ...     StatementRoute.CYPHER_EXPLAIN,
    ...     serialize_cypher("RETURN 1", None, None),
    ...     ExecuteOptions(warm_only=True),
    ... )
    >>> prepared.url
    'http://localhost:6969/v2/cypher/explain'
    >>> prepared.header_map()["x-helix-database-id"], prepared.header_map()["x-helix-warm"]
    ('db-1', 'true')
    """

    return _prepare(
        base_url,
        route.path,
        api_key,
        database_id,
        options.apply({"Content-Type": "application/json"}),
        body,
    )


def _prepare(
    base_url: str,
    path: str,
    api_key: str | None,
    database_id: str | None,
    headers: Mapping[str, str],
    body: bytes,
) -> PreparedRequest:
    try:
        url = urljoin(base_url.rstrip("/") + "/", path)
    except Exception as exc:
        raise HelixError.invalid_url(str(exc), cause=exc) from exc

    prepared_headers = dict(headers)
    if api_key is not None:
        prepared_headers["Authorization"] = f"Bearer {api_key}"
    if database_id is not None:
        prepared_headers[DATABASE_ID_HEADER] = database_id
    return PreparedRequest(url, tuple(prepared_headers.items()), body)


def serialize_query(query: QueryRequest) -> bytes:
    """Serialize one query with the shared sync and async error contract."""

    try:
        return query.to_json_bytes()
    except Exception as exc:
        raise HelixError.serialization(str(exc), cause=exc) from exc


def decode_response(response_body: bytes) -> Any:
    """Decode the shared empty-or-JSON response contract."""

    if not response_body:
        return None
    try:
        return json.loads(response_body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise HelixError.serialization(str(exc), cause=exc) from exc


def remote_error(
    response_body: bytes,
    fallback: str,
    *,
    status_code: int | None = None,
) -> HelixError:
    """Decode new and legacy error envelopes without rejecting future codes."""

    text = response_body.decode("utf-8", errors="replace")
    try:
        payload = json.loads(text)
    except (json.JSONDecodeError, TypeError):
        payload = None
    if isinstance(payload, dict):
        error = payload.get("error")
        msg = payload.get("msg")
        legacy_code = payload.get("code")
        retryable = payload.get("retryable")
        explicit_retryable = retryable if isinstance(retryable, bool) else None
        if isinstance(error, str) and isinstance(msg, str):
            result = HelixError.remote(
                msg,
                code=error,
                status_code=status_code,
                retryable=explicit_retryable,
            )
            result.server_details = payload.get("details")
            return result
        if isinstance(error, str):
            return HelixError.remote(
                error,
                code=legacy_code if isinstance(legacy_code, str) else None,
                status_code=status_code,
                retryable=explicit_retryable,
            )
    return HelixError.remote(text or fallback, status_code=status_code)


def parse_execute_options(options: Mapping[str, Any], *, embedded: bool) -> ExecuteOptions:
    """Validate ``execute`` and Cypher keyword options without changing caller-owned state."""

    if embedded and options:
        unknown = ", ".join(sorted(options))
        raise HelixError.invalid_request(
            f"embedded mode does not support execute option(s): {unknown}"
        )

    remaining = dict(options)
    writer_only = bool(remaining.pop("writer_only", False))
    warm_only = bool(remaining.pop("warm_only", False))
    await_durability = (
        bool(remaining.pop("await_durability")) if "await_durability" in remaining else None
    )
    if remaining:
        unknown = ", ".join(sorted(remaining))
        raise TypeError(f"unknown execute option(s): {unknown}")
    return ExecuteOptions(writer_only, warm_only, await_durability)
