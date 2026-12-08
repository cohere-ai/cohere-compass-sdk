import json
import uuid
from collections.abc import Callable
from datetime import datetime, timedelta, timezone
from email.utils import format_datetime
from typing import Any, Literal, cast

import httpx
import pytest
import respx
from pydantic import ValidationError
from respx import MockRouter

from cohere_compass import GroupAuthorizationActions, GroupAuthorizationInput
from cohere_compass.clients import CompassClient
from cohere_compass.constants import DEFAULT_COMPASS_COUNT_TIMEOUT, MAX_BULK_DELETE_DOCUMENT_IDS
from cohere_compass.content_types import ParserCapability, supported_file_types
from cohere_compass.exceptions import (
    CompassAuthError,
    CompassClientError,
    CompassError,
    CompassServerError,
    CompassTimeoutError,
)
from cohere_compass.models import (
    CompassDocument,
    GovernanceChange,
    GovernancePermit,
    GovernanceStep,
    SearchFilter,
)
from cohere_compass.models.config import (
    IndexConfig,
    SupportedFileType,
    SupportedFileTypesResponse,
)
from cohere_compass.models.documents import (
    AssetPresignedUrlRequest,
    AssetType,
    CompassDocumentMetadata,
    ContentTypeEnum,
    DeleteDocumentResult,
    DeleteDocumentsResult,
    DeleteDocumentStatus,
    DocumentAttributes,
    ParseableDocument,
    ParseableDocumentConfig,
    UploadDocumentsResult,
)
from cohere_compass.models.indexes import (
    IndexDetails,
    IndexInfo,
    IndexUpdateResponse,
    RetentionPolicy,
    RetentionType,
)
from cohere_compass.models.search import (
    AssetInfo,
    CountBucket,
    CountGroup,
    CountResponse,
    CountValue,
    RelevantSpan,
    RelevantSpansInput,
    SortBy,
    VisualElement,
)
from cohere_compass.models.synchronizers import (
    DataOrigin,
    DataSelector,
    Selector,
    SynchronizerResponse,
    TreeRequest,
    UpsertSynchronizerRequest,
)
from tests.utils import SyncifiedCompassAsyncClient

HTTPMethod = Literal["GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"]


def mock_endpoint(
    method: HTTPMethod,
    url: str,
    status_code: int = 200,
    response_body: Any = None,
    expected_request_body: dict[Any, Any] | None = None,
):
    def decorator(test_func: Callable[..., Any]) -> Callable[..., Any]:
        @respx.mock(assert_all_mocked=True)
        def wrapper(client: CompassClient, respx_mock: MockRouter, *args: Any, **kwargs: Any):
            route = getattr(respx_mock, method.lower())(url).mock(
                return_value=httpx.Response(status_code, json=response_body)
            )

            test_func(client, *args, **kwargs)

            assert route.called, f"Expected {method} {url} to be called"
            assert route.call_count == 1, f"Expected {method} {url} to be called once"

            if expected_request_body is not None:
                request_body = json.loads(route.calls.last.request.content)
                assert request_body == expected_request_body, (
                    f"Expected JSON body {expected_request_body}, got {request_body}"
                )

        return wrapper  # type: ignore

    return decorator


@pytest.fixture
def sync_client():
    return CompassClient(index_url="http://test.com")


@pytest.fixture
def async_client() -> CompassClient:
    return cast(CompassClient, SyncifiedCompassAsyncClient(index_url="http://test.com"))


# A single "client" fixture that selects which one to use
@pytest.fixture(params=["sync_client", "async_client"])
def client(request: pytest.FixtureRequest):
    return request.getfixturevalue(request.param)


@mock_endpoint(
    "DELETE",
    "http://test.com/v1/indexes/test_index/documents/test_id",
    201,
)
def test_delete_url_formatted_with_doc_and_index(client: CompassClient):
    client.delete_document(index_name="test_index", document_id="test_id")


@mock_endpoint(
    "POST",
    "http://test.com/v1/indexes/test_index/documents/_delete",
    200,
    response_body={
        "results": [
            {"document_id": "doc1", "status": "deleted"},
            {"document_id": "doc2", "status": "not_found"},
        ]
    },
    expected_request_body={"document_ids": ["doc1", "doc2"]},
)
def test_delete_documents(client: CompassClient):
    result = client.delete_documents(index_name="test_index", document_ids=["doc1", "doc2"])

    assert result == DeleteDocumentsResult(
        results=[
            DeleteDocumentResult(document_id="doc1", status=DeleteDocumentStatus.Deleted),
            DeleteDocumentResult(document_id="doc2", status=DeleteDocumentStatus.NotFound),
        ]
    )


@pytest.mark.parametrize(
    "document_ids",
    [[], [f"doc{i}" for i in range(MAX_BULK_DELETE_DOCUMENT_IDS + 1)]],
    ids=["empty", "over_limit"],
)
@respx.mock
def test_delete_documents_rejects_invalid_batch_size(
    client: CompassClient, respx_mock: MockRouter, document_ids: list[str]
):
    route = respx_mock.post("http://test.com/v1/indexes/test_index/documents/_delete").mock(
        return_value=httpx.Response(200, json={"results": []})
    )

    with pytest.raises(ValueError, match="document_ids must contain"):
        client.delete_documents(index_name="test_index", document_ids=document_ids)

    assert not route.called


@mock_endpoint(
    "POST",
    "http://test.com/v1/indexes/test_index/documents/_delete",
    200,
    response_body={"results": []},
)
def test_delete_documents_accepts_max_batch_size(client: CompassClient):
    document_ids = [f"doc{i}" for i in range(MAX_BULK_DELETE_DOCUMENT_IDS)]
    client.delete_documents(index_name="test_index", document_ids=document_ids)


@pytest.mark.parametrize(
    ("status_code", "expected_exception"),
    [(403, CompassAuthError), (404, CompassClientError), (409, CompassClientError), (422, CompassClientError)],
)
@respx.mock
def test_delete_documents_maps_client_errors(
    client: CompassClient,
    respx_mock: MockRouter,
    status_code: int,
    expected_exception: type[CompassError],
):
    route = respx_mock.post("http://test.com/v1/indexes/test_index/documents/_delete").mock(
        return_value=httpx.Response(status_code, json={"error": "nope"})
    )

    with pytest.raises(expected_exception) as exc_info:
        client.delete_documents(index_name="test_index", document_ids=["doc1"], max_retries=3, retry_wait=timedelta(0))

    assert exc_info.type is expected_exception
    assert route.call_count == 1


@respx.mock
def test_delete_documents_retries_server_errors(client: CompassClient, respx_mock: MockRouter):
    route = respx_mock.post("http://test.com/v1/indexes/test_index/documents/_delete").mock(
        return_value=httpx.Response(503, json={"error": "unavailable"})
    )

    with pytest.raises(CompassServerError):
        client.delete_documents(index_name="test_index", document_ids=["doc1"], max_retries=3, retry_wait=timedelta(0))

    assert route.call_count == 3


@mock_endpoint(
    "PUT",
    "http://test.com/v1/indexes/test_index",
    200,
)
def test_create_index_formatted_with_index(client: CompassClient):
    client.create_index(index_name="test_index")


@mock_endpoint(
    "PUT",
    "http://test.com/v1/indexes/test_index",
    200,
    {"number_of_shards": 5},
)
def test_create_index_with_index_config(client: CompassClient):
    client.create_index(index_name="test_index", index_config=IndexConfig(number_of_shards=5))


@mock_endpoint(
    "PUT",
    "http://test.com/v1/indexes/test_index",
    200,
    {"description": "Quarterly finance reports."},
)
def test_create_index_with_description(client: CompassClient):
    client.create_index(index_name="test_index", index_config=IndexConfig(description="Quarterly finance reports."))


def test_index_config_rejects_overlong_description():
    with pytest.raises(ValidationError):
        IndexConfig(description="x" * 1001)


@mock_endpoint(
    "PATCH",
    "http://test.com/v1/indexes/test_index",
    200,
    response_body={"description": "Board meeting minutes."},
    expected_request_body={"description": "Board meeting minutes."},
)
def test_update_index_sets_description(client: CompassClient):
    result = client.update_index(index_name="test_index", description="Board meeting minutes.")
    assert result == IndexUpdateResponse(description="Board meeting minutes.")


@mock_endpoint(
    "PATCH",
    "http://test.com/v1/indexes/test_index",
    200,
    response_body={"description": None},
    expected_request_body={"description": None},
)
def test_update_index_none_clears_description(client: CompassClient):
    result = client.update_index(index_name="test_index", description=None)
    assert result.description is None


@respx.mock
def test_create_index_with_invalid_name(client: CompassClient, respx_mock: MockRouter):
    client = CompassClient(index_url="http://test.com")
    with pytest.raises(ValueError) as exc_info:
        client.create_index(index_name="there/are/slashes/here")
    assert "Invalid index name" in str(exc_info.value)


@respx.mock
def test_create_index_400s_propagated_to_caller(client: CompassClient, respx_mock: MockRouter):
    respx_mock.put("http://test.com/v1/indexes/test-index").mock(
        return_value=httpx.Response(400, json={"error": "invalid request"})
    )
    with pytest.raises(CompassError, match=r'Client error 400: {"error":"invalid request"}'):
        client.create_index(index_name="test-index")


@mock_endpoint(
    "PUT",
    "http://test.com/v1/indexes/test_index/documents",
    200,
    {
        "documents": [
            {
                "chunks": [],
                "content": {},
                "document_id": "",
                "index_fields": [],
                "parent_document_id": "",
                "path": "",
            }
        ],
        "merge_groups_on_conflict": False,
    },
)
def test_put_documents_payload_and_url_exist(client: CompassClient):
    client.insert_docs(index_name="test_index", docs=[CompassDocument()])


@mock_endpoint(
    "PUT",
    "http://test.com/v1/indexes/test_index/documents",
    200,
    {
        "documents": [
            {
                "chunks": [],
                "content": {},
                "document_id": "",
                "index_fields": [],
                "parent_document_id": "",
                "path": "",
            }
        ],
        "merge_groups_on_conflict": False,
    },
)
def test_put_document_payload_and_url_exist(client: CompassClient):
    client.insert_doc(index_name="test_index", doc=CompassDocument())


@respx.mock(assert_all_mocked=True)
def test_put_document_payload_with_invalid_document_id(client: CompassClient, respx_mock: MockRouter):
    doc = CompassDocument(
        filebytes=b"",
        metadata=CompassDocumentMetadata(document_id="bypass-validation", filename="tests/docs/sample.doc"),
    )
    doc.metadata.document_id = "something/with/slashes"
    with pytest.raises(ValidationError) as exc_info:
        client.insert_doc(index_name="test_index", doc=doc)
        assert "String should match pattern" in str(exc_info)


@respx.mock(assert_all_mocked=True)
def test_insert_doc_with_tuple_does_not_throw_attribute_error(client: CompassClient, respx_mock: MockRouter):
    try:
        client.insert_docs(
            index_name="test_index",
            docs=[("filename", Exception("error in processing"))],
        )
    except AttributeError as e:
        pytest.fail(f"Unexpected exception: {e}")


@mock_endpoint(
    "GET",
    "http://test.com/v1/indexes",
    200,
    response_body={
        "indexes": [
            {
                "name": "test_index",
                "count": 1,
                "parent_doc_count": 1,
            }
        ]
    },
)
def test_list_indices_is_valid(client: CompassClient):
    response = client.list_indexes()
    assert response.indexes == [IndexInfo(name="test_index", count=1, parent_doc_count=1)]


@mock_endpoint(
    "GET",
    "http://test.com/v1/indexes",
    200,
    response_body={
        "indexes": [
            {"name": "finance", "count": 1, "parent_doc_count": 1, "description": "Quarterly finance reports."},
        ]
    },
)
def test_list_indexes_parses_description(client: CompassClient):
    response = client.list_indexes()
    assert response.indexes[0].description == "Quarterly finance reports."


@mock_endpoint(
    "GET",
    "http://test.com/v1/indexes/test_index/documents/test_id",
    200,
    response_body={
        "document": {
            "document_id": "test-document-id",
            "path": "test-path",
            "parent_document_id": "test-parent-document-id",
            "content": {
                "field-1": "value-1",
                "field-2": "value-2",
            },
            "index_fields": ["field-1", "field-2"],
            "authorized_groups": ["group-1", "group-2"],
            "chunks": [
                {
                    "chunk_id": "test-chunk-id",
                    "sort_id": 1,
                    "parent_document_id": "test-parent-document-id",
                    "path": "test-path",
                    "content": {
                        "field-1": "value-1",
                        "field-2": "value-2",
                    },
                    "origin": {
                        "field-1": "value-1",
                        "field-2": "value-2",
                    },
                    "assets_info": [
                        {
                            "asset_id": "test-asset-id",
                            "asset_type": AssetType.PAGE_IMAGE,
                            "content_type": "test-content-type",
                            "presigned_url": "test-presigned-url",
                        },
                        {
                            "asset_id": "test-asset-id",
                            "asset_type": AssetType.PAGE_MARKDOWN,
                            "content_type": "test-content-type",
                            "presigned_url": "test-presigned-url",
                        },
                    ],
                }
            ],
        }
    },
)
def test_get_document_is_valid(client: CompassClient):
    document = client.get_document(index_name="test_index", document_id="test_id")

    assert document.document_id == "test-document-id"
    assert document.path == "test-path"
    assert document.parent_document_id == "test-parent-document-id"
    assert document.content == {"field-1": "value-1", "field-2": "value-2"}
    assert document.index_fields == ["field-1", "field-2"]
    assert document.authorized_groups == ["group-1", "group-2"]

    assert document.chunks[0].chunk_id == "test-chunk-id"
    assert document.chunks[0].sort_id == 1
    assert document.chunks[0].parent_document_id == "test-parent-document-id"
    assert document.chunks[0].content == {"field-1": "value-1", "field-2": "value-2"}
    assert document.chunks[0].origin == {"field-1": "value-1", "field-2": "value-2"}

    assert document.chunks[0].assets_info is not None
    assert len(document.chunks[0].assets_info) == 2

    assert document.chunks[0].assets_info[0].asset_id == "test-asset-id"
    assert document.chunks[0].assets_info[0].asset_type == AssetType.PAGE_IMAGE
    assert document.chunks[0].assets_info[0].content_type == "test-content-type"
    assert document.chunks[0].assets_info[0].presigned_url == "test-presigned-url"

    assert document.chunks[0].assets_info[1].asset_id == "test-asset-id"

    assert document.chunks[0].assets_info[1].asset_type == AssetType.PAGE_MARKDOWN
    assert document.chunks[0].assets_info[1].content_type == "test-content-type"
    assert document.chunks[0].assets_info[1].presigned_url == "test-presigned-url"


@mock_endpoint(
    "POST",
    "http://test.com/v1/indexes/test_index/_refresh",
    200,
)
def test_refresh_is_valid(client: CompassClient):
    client.refresh_index(index_name="test_index")


@mock_endpoint(
    "POST",
    "http://test.com/v1/indexes/test_index/documents/test_id/_add_attributes",
    200,
    {"fake": "context"},
)
def test_add_attributes_is_valid(client: CompassClient):
    attrs = DocumentAttributes()
    attrs.fake = "context"
    client.add_attributes(
        index_name="test_index",
        document_id="test_id",
        attributes=attrs,
    )


def test_get_document_asset_with_json_asset(client: CompassClient, respx_mock: MockRouter):
    respx_mock.get("http://test.com/v1/indexes/test_index/documents/test_id/assets/test_asset_id").mock(
        return_value=httpx.Response(
            200,
            json={"test": "test"},
            headers={"Content-Type": "application/json"},
        ),
    )
    asset, content_type = client.get_document_asset(
        index_name="test_index", document_id="test_id", asset_id="test_asset_id"
    )

    assert isinstance(asset, dict)
    assert asset == {"test": "test"}
    assert content_type == "application/json"


def test_get_document_asset_markdown(respx_mock: MockRouter):
    respx_mock.get("http://test.com/v1/indexes/test_index/documents/test_id/assets/test_asset_id").mock(
        return_value=httpx.Response(
            200,
            text="# Test",
            headers={"Content-Type": "text/markdown"},
        ),
    )
    compass = CompassClient(index_url="http://test.com")
    asset, content_type = compass.get_document_asset(
        index_name="test_index", document_id="test_id", asset_id="test_asset_id"
    )
    assert isinstance(asset, str)
    assert asset == "# Test"
    assert content_type == "text/markdown"


def test_get_document_asset_image(client: CompassClient, respx_mock: MockRouter):
    respx_mock.get("http://test.com/v1/indexes/test_index/documents/test_id/assets/test_asset_id").mock(
        return_value=httpx.Response(
            200,
            content=b"test",
            headers={"Content-Type": "image/png"},
        ),
    )
    asset, content_type = client.get_document_asset(
        index_name="test_index", document_id="test_id", asset_id="test_asset_id"
    )
    assert isinstance(asset, bytes)
    assert asset == b"test"
    assert content_type == "image/png"


@pytest.mark.parametrize(
    ("content_type", "body", "expected"),
    [
        # Compass appends a charset to text media types.
        ("text/markdown; charset=utf-8", b"# Test", "# Test"),
        ("text/csv; charset=utf-8", b"a,b\n1,2\n", "a,b\n1,2\n"),
        ("text/plain", b"plain text", "plain text"),
        ("application/json; charset=utf-8", b'{"test": "test"}', {"test": "test"}),
        ("application/problem+json", b'{"title": "x"}', {"title": "x"}),
        # Raw file assets keep the original upload's type.
        ("application/pdf", b"%PDF-1.7 binary", b"%PDF-1.7 binary"),
        ("application/octet-stream", b"\x00\x01\x02", b"\x00\x01\x02"),
        ("image/gif", b"GIF89a", b"GIF89a"),
        ("video/mp4", b"fake-mp4", b"fake-mp4"),
    ],
)
def test_get_document_asset_decodes_by_media_type(
    client: CompassClient,
    respx_mock: MockRouter,
    content_type: str,
    body: bytes,
    expected: str | bytes | dict[str, str],
):
    respx_mock.get("http://test.com/v1/indexes/test_index/documents/test_id/assets/test_asset_id").mock(
        return_value=httpx.Response(200, content=body, headers={"Content-Type": content_type}),
    )
    asset, returned_content_type = client.get_document_asset(
        index_name="test_index", document_id="test_id", asset_id="test_asset_id"
    )
    assert type(asset) is type(expected)
    assert asset == expected
    assert returned_content_type == content_type


def test_get_media_clip(client: CompassClient, respx_mock: MockRouter):
    route = respx_mock.get(
        "http://test.com/v1/indexes/test_index/documents/doc_audio/assets/audio_asset_id",
        params={"start_time": "1.5", "end_time": "3.0"},
    ).mock(
        return_value=httpx.Response(
            200,
            content=b"fake-wav-bytes",
            headers={"Content-Type": "audio/wav"},
        ),
    )
    clip, content_type = client.get_media_clip(
        index_name="test_index",
        document_id="doc_audio",
        asset_id="audio_asset_id",
        start_time=1.5,
        end_time=3.0,
    )
    assert route.called
    assert isinstance(clip, bytes)
    assert clip == b"fake-wav-bytes"
    assert content_type == "audio/wav"


def test_direct_search_is_valid(client: CompassClient, respx_mock: MockRouter):
    route = respx_mock.post("http://test.com/v1/indexes/test_index/_direct_search").mock(
        return_value=httpx.Response(
            200,
            json={"hits": [], "scroll_id": "test_scroll_id"},
        )
    )

    client.direct_search(index_name="test_index", query={"match_all": {}})

    assert route.called
    assert route.call_count == 1

    req_sent = json.loads(route.calls.last.request.content)
    assert "query" in req_sent
    assert "size" in req_sent


def test_direct_search_scroll_is_valid(client: CompassClient, respx_mock: MockRouter):
    index_name = "test_index"
    route = respx_mock.post(
        f"http://test.com/v1/indexes/{index_name}/_direct_search/scroll",
    ).mock(
        return_value=httpx.Response(
            200,
            json={
                "hits": [],
                "scroll_id": "test_scroll_id",
            },
        )
    )

    client.direct_search_scroll(
        scroll_id="test_scroll_id",
        index_name=index_name,
        scroll="5m",
    )

    assert route.called
    assert route.call_count == 1

    req_sent = json.loads(route.calls.last.request.content)
    assert req_sent["scroll_id"] == "test_scroll_id"
    assert req_sent["scroll"] == "5m"


@respx.mock
def test_direct_search_with_sort_by_single_field(client: CompassClient, respx_mock: MockRouter):
    route = respx_mock.post("http://test.com/v1/indexes/test_index/_direct_search").mock(
        return_value=httpx.Response(200, json={"hits": [], "scroll_id": "test_scroll_id"})
    )

    sort_by = [SortBy(field="created_at", order="desc")]
    client.direct_search(index_name="test_index", query={"match_all": {}}, sort_by=sort_by)

    assert route.called
    payload = json.loads(route.calls.last.request.content)
    assert "sort_by" in payload
    assert payload["sort_by"] == [{"field": "created_at", "order": "desc"}]


@respx.mock
def test_direct_search_with_sort_by_multiple_fields(client: CompassClient, respx_mock: MockRouter):
    route = respx_mock.post("http://test.com/v1/indexes/test_index/_direct_search").mock(
        return_value=httpx.Response(200, json={"hits": [], "scroll_id": "test_scroll_id"})
    )

    sort_by = [
        SortBy(field="created_at", order="desc"),
        SortBy(field="score", order="asc"),
    ]
    client.direct_search(index_name="test_index", query={"match_all": {}}, sort_by=sort_by)

    assert route.called
    payload = json.loads(route.calls.last.request.content)
    assert "sort_by" in payload
    assert payload["sort_by"] == [
        {"field": "created_at", "order": "desc"},
        {"field": "score", "order": "asc"},
    ]


@respx.mock
def test_direct_search_without_sort_by(client: CompassClient, respx_mock: MockRouter):
    route = respx_mock.post("http://test.com/v1/indexes/test_index/_direct_search").mock(
        return_value=httpx.Response(200, json={"hits": [], "scroll_id": "test_scroll_id"})
    )

    client.direct_search(index_name="test_index", query={"match_all": {}})

    assert route.called
    payload = json.loads(route.calls.last.request.content)
    assert "sort_by" not in payload or payload["sort_by"] is None


COUNT_URL = "http://test.com/v1/indexes/test_index/_count"


@mock_endpoint(
    "POST",
    COUNT_URL,
    response_body={
        "chunk_count": 1200,
        "document_count": 41,
        "group_by": {
            "field": "content.file_type.keyword",
            "cardinality": 3,
            "values": [
                {"value": "pdf", "chunk_count": 900, "document_count": 30},
                {"value": 2026, "chunk_count": 200, "document_count": 7},
                {"value": 1.5, "chunk_count": 80, "document_count": 3},
            ],
            "other_chunk_count": 0,
            "chunk_count_error_upper_bound": 0,
            "missing": {"chunk_count": 20, "document_count": 1},
        },
    },
    expected_request_body={
        "query": {"term": {"content.source_system.keyword": "fda"}},
        "group_by": "content.file_type.keyword",
        "group_size": 50,
        "group_scopes": ["group-b", "group-a"],
    },
)
def test_count_grouped(client: CompassClient):
    result = client.count(
        index_name="test_index",
        query={"term": {"content.source_system.keyword": "fda"}},
        group_by="content.file_type.keyword",
        group_size=50,
        group_scopes=["group-b", "group-a"],
    )

    assert result == CountResponse(
        chunk_count=1200,
        document_count=41,
        group_by=CountGroup(
            field="content.file_type.keyword",
            cardinality=3,
            values=[
                CountValue(value="pdf", chunk_count=900, document_count=30),
                CountValue(value=2026, chunk_count=200, document_count=7),
                CountValue(value=1.5, chunk_count=80, document_count=3),
            ],
            other_chunk_count=0,
            chunk_count_error_upper_bound=0,
            missing=CountBucket(chunk_count=20, document_count=1),
        ),
    )
    assert result.group_by is not None
    assert [type(value.value) for value in result.group_by.values] == [str, int, float]


@mock_endpoint(
    "POST",
    COUNT_URL,
    response_body={"chunk_count": 7, "document_count": 3},
    expected_request_body={"group_size": 100},
)
def test_count_everything(client: CompassClient):
    """Without arguments, the body leaves out query, group_by and group_scopes, so the server counts every chunk."""
    assert client.count(index_name="test_index") == CountResponse(chunk_count=7, document_count=3)


@pytest.mark.parametrize(
    ("status_code", "expected_exception"),
    [
        (400, CompassClientError),
        (404, CompassClientError),
        (429, CompassClientError),
        (503, CompassServerError),
        (504, CompassServerError),
    ],
)
@respx.mock
def test_count_sends_once_by_default(
    client: CompassClient,
    respx_mock: MockRouter,
    status_code: int,
    expected_exception: type[CompassClientError | CompassServerError],
):
    """A retry runs the whole count again, so a refused count is not retried unless the caller asks."""
    route = respx_mock.post(COUNT_URL).mock(return_value=httpx.Response(status_code, json={"detail": "refused"}))

    with pytest.raises(expected_exception) as exc_info:
        client.count(index_name="test_index", retry_wait=timedelta(0))

    assert exc_info.value.code == status_code
    assert route.call_count == 1


@respx.mock
def test_count_timeout_is_not_retried_by_default(client: CompassClient, respx_mock: MockRouter):
    route = respx_mock.post(COUNT_URL).mock(side_effect=httpx.ReadTimeout("Request timeout"))

    with pytest.raises(CompassTimeoutError):
        client.count(index_name="test_index", retry_wait=timedelta(0))

    assert route.call_count == 1


@respx.mock
def test_count_retries_when_asked(client: CompassClient, respx_mock: MockRouter):
    route = respx_mock.post(COUNT_URL).mock(return_value=httpx.Response(503, json={"detail": "unavailable"}))

    with pytest.raises(CompassServerError):
        client.count(index_name="test_index", max_retries=3, retry_wait=timedelta(0))

    assert route.call_count == 3


@pytest.mark.parametrize("client_class", [CompassClient, SyncifiedCompassAsyncClient], ids=["sync", "async"])
@pytest.mark.parametrize(
    ("client_timeout", "count_timeout", "expected_timeout"),
    [
        (None, None, DEFAULT_COMPASS_COUNT_TIMEOUT),
        (timedelta(minutes=5), None, timedelta(minutes=5)),
        (timedelta(minutes=5), timedelta(seconds=30), timedelta(seconds=30)),
    ],
    ids=["default", "longer_client_timeout", "explicit"],
)
@respx.mock
def test_count_timeout_outlasts_the_server_limit(
    respx_mock: MockRouter,
    client_class: type[CompassClient | SyncifiedCompassAsyncClient],
    client_timeout: timedelta | None,
    count_timeout: timedelta | None,
    expected_timeout: timedelta,
):
    """Counts wait at least DEFAULT_COMPASS_COUNT_TIMEOUT, longer than the client default, unless told otherwise."""
    client = cast(CompassClient, client_class(index_url="http://test.com", timeout=client_timeout))
    route = respx_mock.post(COUNT_URL).mock(
        return_value=httpx.Response(200, json={"chunk_count": 0, "document_count": 0})
    )

    client.count(index_name="test_index", timeout=count_timeout)

    assert route.calls.last.request.extensions["timeout"]["read"] == expected_timeout.total_seconds()


@respx.mock
def test_get_models(client: CompassClient, respx_mock: MockRouter):
    route = respx_mock.get("http://test.com/v1/config/models").mock(
        return_value=httpx.Response(
            200,
            json={
                "dense": [
                    "embed-english-v3.0",
                    "embed-multilingual-v3.0",
                    "embed-v4.0",
                ],
                "sparse": [
                    "sparse-v1.0",
                    "sparse-multilingual-v1.0",
                ],
                "rerank": [
                    "rerank-v3.5",
                ],
            },
        )
    )

    result = client.get_models()

    assert route.called
    assert result == {
        "dense": [
            "embed-english-v3.0",
            "embed-multilingual-v3.0",
            "embed-v4.0",
        ],
        "sparse": [
            "sparse-v1.0",
            "sparse-multilingual-v1.0",
        ],
        "rerank": [
            "rerank-v3.5",
        ],
    }


@mock_endpoint(
    "GET",
    "http://test.com/v1/config/supported-file-types",
    200,
    response_body={
        "file_types": [
            {
                "content_type": "application/pdf",
                "parser_family": "pdf",
                "mime_types": ["application/pdf"],
                "extensions": [".pdf"],
            },
            {
                "content_type": "text/html",
                "parser_family": "unstructured",
                "mime_types": ["text/html"],
                "extensions": [".htm", ".html"],
            },
            {
                "content_type": "application/octet-stream",
                "parser_family": "unstructured",
                "mime_types": ["application/octet-stream"],
                "extensions": [],
            },
        ]
    },
)
def test_get_supported_file_types_returns_parsed_response(client: CompassClient):
    """Each advertised format is parsed into a SupportedFileType with its declarations and routing."""
    result = client.get_supported_file_types()

    assert result == SupportedFileTypesResponse(
        file_types=[
            SupportedFileType(
                content_type="application/pdf",
                parser_family="pdf",
                mime_types=["application/pdf"],
                extensions=[".pdf"],
            ),
            SupportedFileType(
                content_type="text/html",
                parser_family="unstructured",
                mime_types=["text/html"],
                extensions=[".htm", ".html"],
            ),
            SupportedFileType(
                content_type="application/octet-stream",
                parser_family="unstructured",
                mime_types=["application/octet-stream"],
                extensions=[],
            ),
        ]
    )


@mock_endpoint(
    "GET",
    "http://test.com/v1/config/supported-file-types",
    200,
    response_body={
        "file_types": [
            {
                "content_type": "application/x-not-in-sdk-enum",
                "parser_family": "not-a-known-family",
                "mime_types": ["application/x-not-in-sdk-enum"],
                "extensions": [".weird"],
            }
        ]
    },
)
def test_get_supported_file_types_accepts_values_unknown_to_the_sdk(client: CompassClient):
    """A newer deployment advertising a content type or parser family the SDK lacks must still parse."""
    result = client.get_supported_file_types()

    assert result.mime_types == {"application/x-not-in-sdk-enum"}
    assert result.file_types[0].content_type == "application/x-not-in-sdk-enum"
    assert result.file_types[0].parser_family == "not-a-known-family"


@mock_endpoint(
    "GET",
    "http://test.com/v1/config/supported-file-types",
    200,
    response_body={
        "file_types": [
            {"mime_types": ["application/pdf"], "extensions": [".pdf"]},
            {
                "mime_types": [
                    "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                    "application/xlsx",
                ],
                "extensions": [".xlsx"],
            },
            {"mime_types": ["application/x-not-in-sdk-enum"], "extensions": [".weird"]},
        ]
    },
)
def test_get_supported_file_types_omitting_content_type_and_parser_family_fills_them_in(client: CompassClient):
    """Omitted fields come from the first MIME type and the SDK's built-in table, else unstructured."""
    result = client.get_supported_file_types()

    assert [(file_type.content_type, file_type.parser_family) for file_type in result.file_types] == [
        ("application/pdf", "pdf"),
        ("application/vnd.openxmlformats-officedocument.spreadsheetml.sheet", "spreadsheet"),
        ("application/x-not-in-sdk-enum", "unstructured"),
    ]


@mock_endpoint(
    "GET",
    "http://test.com/v1/config/supported-file-types",
    200,
    response_body={"file_types": []},
)
def test_get_supported_file_types_handles_empty_file_types(client: CompassClient):
    """A deployment advertising nothing yields an empty response rather than an error."""
    result = client.get_supported_file_types()

    assert result.file_types == []
    assert result.mime_types == set()


@mock_endpoint(
    "GET",
    "http://test.com/v1/config/supported-file-types",
    404,
    response_body={"detail": "Not Found"},
)
def test_get_supported_file_types_falls_back_on_older_deployment(client: CompassClient):
    result = client.get_supported_file_types()

    assert result == supported_file_types()


@mock_endpoint(
    "GET",
    "http://test.com/v1/config/supported-file-types",
    404,
    response_body={"detail": "Not Found"},
)
def test_get_supported_file_types_raises_when_fallback_disabled(client: CompassClient):
    with pytest.raises(CompassClientError) as exc_info:
        client.get_supported_file_types(fallback_on_failure=False)

    assert exc_info.value.code == 404


@respx.mock
def test_get_supported_file_types_falls_back_on_timeout(client: CompassClient, respx_mock: MockRouter):
    respx_mock.get("http://test.com/v1/config/supported-file-types").mock(
        side_effect=httpx.TimeoutException("Request timeout")
    )

    result = client.get_supported_file_types(max_retries=1, retry_wait=timedelta(0))

    assert result == supported_file_types()


@mock_endpoint(
    "GET",
    "http://test.com/v1/config/supported-file-types",
    404,
    response_body={"detail": "Not Found"},
)
def test_get_supported_file_types_fallback_includes_known_capabilities(client: CompassClient):
    result = client.get_supported_file_types(capabilities=[ParserCapability.ASR])

    assert result == supported_file_types([ParserCapability.ASR])
    assert result.supports(filename="interview.mp3") is True
    assert result.supports(filename="clip.mp4") is False


@mock_endpoint(
    "GET",
    "http://test.com/v1/config/supported-file-types",
    401,
    response_body={"detail": "Unauthorized"},
)
def test_get_supported_file_types_does_not_fallback_on_auth_error(client: CompassClient):
    with pytest.raises(CompassAuthError):
        client.get_supported_file_types()


@respx.mock
def test_get_index_details(client: CompassClient, respx_mock: MockRouter):
    route = respx_mock.get("http://test.com/v1/indexes/test_index").mock(
        return_value=httpx.Response(
            200,
            json={
                "name": "test_index",
                "count": 10,
                "parent_doc_count": 20,
                "dense_model": "embed-english-v3.0",
                "sparse_model": "sparse-v1.0",
                "analyzer": "english",
                "store_size_bytes": 1048576,
                "primary_store_size_bytes": 524288,
                "primary_shard_count": 5,
                "replica_count": 1,
                "health": "green",
            },
        )
    )

    result = client.get_index_details(index_name="test_index")

    assert route.called
    assert result == IndexDetails(
        name="test_index",
        count=10,
        parent_doc_count=20,
        dense_model="embed-english-v3.0",
        sparse_model="sparse-v1.0",
        analyzer="english",
        store_size_bytes=1048576,
        primary_store_size_bytes=524288,
        primary_shard_count=5,
        replica_count=1,
        health="green",
    )


@respx.mock
def test_upload_document(client: CompassClient, respx_mock: MockRouter):
    upload_id = uuid.uuid4()
    document_id = "test_document_id"

    route = respx_mock.post("http://test.com/v1/indexes/test_index/documents/upload").mock(
        return_value=httpx.Response(200, json={"upload_id": str(upload_id), "document_ids": [document_id]})
    )

    result = client.upload_document(
        index_name="test_index",
        filename="test.pdf",
        filebytes=b"test content",
        content_type=ContentTypeEnum.ApplicationPdf,
        document_id=document_id,
    )

    assert route.called
    assert result == UploadDocumentsResult(upload_id=upload_id, document_ids=[document_id])


@respx.mock
def test_upload_document_with_authorized_groups(client: CompassClient, respx_mock: MockRouter):
    upload_id = uuid.uuid4()
    document_id = "test_document_id"

    route = respx_mock.post("http://test.com/v1/indexes/test_index/documents/upload").mock(
        return_value=httpx.Response(200, json={"upload_id": str(upload_id), "document_ids": [document_id]})
    )

    result = client.upload_document(
        index_name="test_index",
        filename="test.pdf",
        filebytes=b"test content",
        content_type=ContentTypeEnum.ApplicationPdf,
        document_id=document_id,
        authorized_groups=["group1", "group2"],
    )

    assert route.called
    assert result == UploadDocumentsResult(upload_id=upload_id, document_ids=[document_id])

    # Verify the request payload includes authorized_groups
    request = route.calls.last.request
    request_body = json.loads(request.content)
    assert "authorized_groups" in request_body
    assert request_body["authorized_groups"] == ["group1", "group2"]


@pytest.mark.parametrize(
    ("config", "expected"),
    [
        (ParseableDocumentConfig(index_fields=[" title ", "text"]), ["title", "text"]),
        (ParseableDocumentConfig(), None),
    ],
)
@respx.mock
def test_upload_document_index_fields(
    client: CompassClient,
    respx_mock: MockRouter,
    config: ParseableDocumentConfig,
    expected: list[str] | None,
):
    """index_fields is sent stripped when set and left out of the body when not, so older servers see no change."""
    route = respx_mock.post("http://test.com/v1/indexes/test_index/documents/upload").mock(
        return_value=httpx.Response(200, json={"upload_id": str(uuid.uuid4()), "document_ids": ["doc"]})
    )

    client.upload_document(
        index_name="test_index",
        filename="test.pdf",
        filebytes=b"test content",
        document_id="doc",
        config=config,
    )

    doc_config = json.loads(route.calls.last.request.content)["documents"][0]["config"]
    assert doc_config.get("index_fields") == expected
    assert ("index_fields" in doc_config) == (expected is not None)


@pytest.mark.parametrize("index_fields", [[""], ["   "]])
def test_parseable_document_config_rejects_blank_index_fields(index_fields: list[str]):
    with pytest.raises(ValidationError):
        ParseableDocumentConfig(index_fields=index_fields)


@respx.mock
def test_upload_document_status(client: CompassClient, respx_mock: MockRouter):
    upload_id = uuid.uuid4()

    route = respx_mock.get(f"http://test.com/v1/indexes/test_index/documents/upload/{upload_id}").mock(
        return_value=httpx.Response(
            200,
            json=[
                {
                    "upload_id": str(upload_id),
                    "document_id": "doc123",
                    "destinations": ["destination1", "destination2"],
                    "file_name": "test.pdf",
                    "state": "completed",
                    "last_error": None,
                    "parsed_presigned_url": "test-presigned-url",
                }
            ],
        )
    )

    result = client.upload_document_status(index_name="test_index", upload_id=upload_id)

    assert route.called

    assert result[0].upload_id == upload_id
    assert result[0].document_id == "doc123"
    assert result[0].destinations == ["destination1", "destination2"]
    assert result[0].file_name == "test.pdf"
    assert result[0].state == "completed"
    assert result[0].last_error is None
    assert result[0].parsed_presigned_url == "test-presigned-url"


@respx.mock
def test_bulk_upload_document_status(client: CompassClient, respx_mock: MockRouter):
    upload_id_1 = uuid.uuid4()
    upload_id_2 = uuid.uuid4()

    route = respx_mock.post("http://test.com/v1/indexes/test_index/documents/uploads").mock(
        return_value=httpx.Response(
            200,
            json=[
                {
                    "upload_id": str(upload_id_1),
                    "statuses": [
                        {
                            "upload_id": str(upload_id_1),
                            "document_id": "doc-abc",
                            "destinations": ["test_index"],
                            "file_name": "report.pdf",
                            "state": "COMPLETED",
                            "last_error": None,
                            "parsed_presigned_url": "https://presigned-url",
                        }
                    ],
                },
                {
                    "upload_id": str(upload_id_2),
                    "statuses": [],
                },
            ],
        )
    )

    result = client.bulk_upload_document_status(
        index_name="test_index",
        upload_ids=[upload_id_1, upload_id_2],
    )

    assert route.called

    request_body = json.loads(route.calls.last.request.content)
    assert request_body == {"upload_ids": [str(upload_id_1), str(upload_id_2)]}

    assert len(result) == 2

    assert result[0].upload_id == upload_id_1
    assert len(result[0].statuses) == 1
    assert result[0].statuses[0].upload_id == upload_id_1
    assert result[0].statuses[0].document_id == "doc-abc"
    assert result[0].statuses[0].destinations == ["test_index"]
    assert result[0].statuses[0].file_name == "report.pdf"
    assert result[0].statuses[0].state == "COMPLETED"
    assert result[0].statuses[0].last_error is None
    assert result[0].statuses[0].parsed_presigned_url == "https://presigned-url"

    assert result[1].upload_id == upload_id_2
    assert result[1].statuses == []


@respx.mock
def test_download_parsed_document(client: CompassClient, respx_mock: MockRouter):
    upload_id = uuid.uuid4()

    route = respx_mock.get(f"http://test.com/v1/indexes/test_index/documents/upload/{upload_id}/_download").mock(
        return_value=httpx.Response(
            200,
            json=[
                {
                    "upload_id": str(upload_id),
                    "document_id": "doc123",
                    "documents": [],
                    "state": "completed",
                }
            ],
        )
    )

    result = client.download_parsed_document(index_name="test_index", upload_id=upload_id)

    assert route.called
    assert result[0].upload_id == upload_id
    assert result[0].document_id == "doc123"
    assert result[0].state == "completed"


@respx.mock
def test_search_documents(client: CompassClient, respx_mock: MockRouter):
    route = respx_mock.post("http://test.com/v1/indexes/test_index/documents/_search").mock(
        return_value=httpx.Response(
            200,
            json={
                "hits": [
                    {
                        "document_id": "doc1",
                        "score": 0.9,
                        "content": {"text": "test"},
                        "path": "test1.pdf",
                        "parent_document_id": "parent1",
                        "chunks": [],
                    },
                    {
                        "document_id": "doc2",
                        "score": 0.8,
                        "content": {"text": "test2"},
                        "path": "test2.pdf",
                        "parent_document_id": "parent2",
                        "chunks": [],
                    },
                ]
            },
        )
    )

    result = client.search_documents(index_name="test_index", query="test query", top_k=10)

    assert route.called
    assert len(result.hits) == 2
    assert result.hits[0].score == 0.9


@respx.mock
def test_search_chunks(client: CompassClient, respx_mock: MockRouter):
    route = respx_mock.post("http://test.com/v1/indexes/test_index/documents/_search_chunks").mock(
        return_value=httpx.Response(
            200,
            json={
                "hits": [
                    {
                        "chunk_id": "chunk1",
                        "score": 0.95,
                        "text": "chunk text 1",
                        "content": {},
                        "parent_document_id": "doc1",
                        "document_id": "chunk1",
                        "sort_id": 0,
                        "path": "test.pdf",
                    },
                    {
                        "chunk_id": "chunk2",
                        "score": 0.85,
                        "text": "chunk text 2",
                        "content": {},
                        "parent_document_id": "doc2",
                        "document_id": "chunk2",
                        "sort_id": 1,
                        "path": "test.pdf",
                    },
                ]
            },
        )
    )

    result = client.search_chunks(index_name="test_index", query="test query", top_k=5)

    assert route.called
    assert len(result.hits) == 2
    assert result.hits[0].score == 0.95


GROUP_SCOPED_SEARCHES = [
    pytest.param("search_documents", "documents/_search", {"query": "test query"}, id="search_documents"),
    pytest.param("search_chunks", "documents/_search_chunks", {"query": "test query"}, id="search_chunks"),
    pytest.param("direct_search", "_direct_search", {"query": {"match_all": {}}}, id="direct_search"),
]


@pytest.mark.parametrize(("method_name", "path", "search_kwargs"), GROUP_SCOPED_SEARCHES)
@pytest.mark.parametrize("group_scopes", [["group-b", "group-a"], []], ids=["scopes", "empty"])
@respx.mock
def test_search_with_group_scopes_sends_them_in_body(
    client: CompassClient,
    respx_mock: MockRouter,
    method_name: str,
    path: str,
    search_kwargs: dict[str, Any],
    group_scopes: list[str],
):
    """Scoped searches send group_scopes as given, and an empty list is sent for the server to reject with 400."""
    route = respx_mock.post(f"http://test.com/v1/indexes/test_index/{path}").mock(
        return_value=httpx.Response(200, json={"hits": []})
    )

    getattr(client, method_name)(index_name="test_index", group_scopes=group_scopes, **search_kwargs)

    assert json.loads(route.calls.last.request.content)["group_scopes"] == group_scopes


@pytest.mark.parametrize(("method_name", "path", "search_kwargs"), GROUP_SCOPED_SEARCHES)
@respx.mock
def test_search_without_group_scopes_omits_them_from_body(
    client: CompassClient,
    respx_mock: MockRouter,
    method_name: str,
    path: str,
    search_kwargs: dict[str, Any],
):
    """Searches with group_scopes=None leave the field out of the body, so the request is unchanged for any server."""
    route = respx_mock.post(f"http://test.com/v1/indexes/test_index/{path}").mock(
        return_value=httpx.Response(200, json={"hits": []})
    )

    getattr(client, method_name)(index_name="test_index", group_scopes=None, **search_kwargs)

    assert "group_scopes" not in json.loads(route.calls.last.request.content)


RERANKED_SEARCHES = [
    pytest.param("search_documents", "documents/_search", id="search_documents"),
    pytest.param("search_chunks", "documents/_search_chunks", id="search_chunks"),
]


@pytest.mark.parametrize(("method_name", "path"), RERANKED_SEARCHES)
@pytest.mark.parametrize(
    ("relevant_spans", "expected"),
    [
        (RelevantSpansInput(), {"mode": "enabled"}),
        (
            RelevantSpansInput(threshold=0.4, max_spans=3),
            {"mode": "enabled", "threshold": 0.4, "max_spans": 3},
        ),
        (RelevantSpansInput(mode="disabled"), {"mode": "disabled"}),
    ],
    ids=["defaults", "threshold-and-max", "disabled"],
)
@respx.mock
def test_search_with_relevant_spans_sends_them_in_body(
    client: CompassClient,
    respx_mock: MockRouter,
    method_name: str,
    path: str,
    relevant_spans: RelevantSpansInput,
    expected: dict[str, Any],
):
    """relevant_spans is sent with only the options that were set, so the server applies its own defaults."""
    route = respx_mock.post(f"http://test.com/v1/indexes/test_index/{path}").mock(
        return_value=httpx.Response(200, json={"hits": []})
    )

    getattr(client, method_name)(index_name="test_index", query="test query", relevant_spans=relevant_spans)

    assert json.loads(route.calls.last.request.content)["relevant_spans"] == expected


@pytest.mark.parametrize(("method_name", "path"), RERANKED_SEARCHES)
@respx.mock
def test_search_without_relevant_spans_omits_them_from_body(
    client: CompassClient,
    respx_mock: MockRouter,
    method_name: str,
    path: str,
):
    """Searches without relevant_spans leave the field out of the body, so older servers see the same request."""
    route = respx_mock.post(f"http://test.com/v1/indexes/test_index/{path}").mock(
        return_value=httpx.Response(200, json={"hits": []})
    )

    getattr(client, method_name)(index_name="test_index", query="test query")

    assert "relevant_spans" not in json.loads(route.calls.last.request.content)


@pytest.mark.parametrize(
    ("threshold", "max_spans"),
    [(-0.1, None), (1.1, None), (None, 0)],
    ids=["threshold-below-0", "threshold-above-1", "max-spans-0"],
)
def test_relevant_spans_input_rejects_out_of_range_options(threshold: float | None, max_spans: int | None):
    with pytest.raises(ValidationError):
        RelevantSpansInput(threshold=threshold, max_spans=max_spans)


# The first span omits field, as servers that predate it send; the others name their field.
SPANS_JSON = [
    {"start": 0, "end": 5, "score": 0.9, "text": "Hello"},
    {"field": "text", "start": 13, "end": 18, "score": 0.6, "text": "world"},
    {"field": "meta", "start": 0, "end": 8, "score": 0.3, "text": "Greeting"},
]
SPANS = [
    RelevantSpan(field="text", start=0, end=5, score=0.9, text="Hello"),
    RelevantSpan(field="text", start=13, end=18, score=0.6, text="world"),
    RelevantSpan(field="meta", start=0, end=8, score=0.3, text="Greeting"),
]


def _chunk_json(chunk_id: str, spans: object) -> dict[str, Any]:
    chunk: dict[str, Any] = {
        "chunk_id": chunk_id,
        "score": 0.9,
        "content": {"text": "Hello, there, world", "meta": "Greeting"},
        "parent_document_id": "doc1",
        "sort_id": 0,
        "path": "test.pdf",
    }
    if spans != "omitted":
        chunk["relevant_spans"] = spans
    return chunk


SPANS_RESPONSES = [
    pytest.param(SPANS_JSON, SPANS, id="spans"),
    pytest.param([], [], id="reranked-no-span-passed"),
    pytest.param(None, None, id="null"),
    pytest.param("omitted", None, id="omitted-by-older-server"),
]


@pytest.mark.parametrize(("spans_json", "expected"), SPANS_RESPONSES)
@respx.mock
def test_search_chunks_parses_relevant_spans(
    client: CompassClient, respx_mock: MockRouter, spans_json: object, expected: list[RelevantSpan] | None
):
    respx_mock.post("http://test.com/v1/indexes/test_index/documents/_search_chunks").mock(
        return_value=httpx.Response(200, json={"hits": [{**_chunk_json("chunk1", spans_json), "document_id": "doc1"}]})
    )

    result = client.search_chunks(index_name="test_index", query="test query")

    assert result.hits[0].relevant_spans == expected


@pytest.mark.parametrize(("spans_json", "expected"), SPANS_RESPONSES)
@respx.mock
def test_search_documents_parses_relevant_spans(
    client: CompassClient, respx_mock: MockRouter, spans_json: object, expected: list[RelevantSpan] | None
):
    document = {
        "document_id": "doc1",
        "score": 0.9,
        "content": {"text": "Hello, there, world"},
        "path": "test.pdf",
        "parent_document_id": "doc1",
        "chunks": [_chunk_json("chunk1", spans_json)],
    }
    respx_mock.post("http://test.com/v1/indexes/test_index/documents/_search").mock(
        return_value=httpx.Response(200, json={"hits": [document]})
    )

    result = client.search_documents(index_name="test_index", query="test query")

    assert result.hits[0].chunks[0].relevant_spans == expected


@respx.mock
def test_update_group_authorization(client: CompassClient, respx_mock: MockRouter):
    route = respx_mock.post("http://test.com/v1/indexes/test_index/group_authorization").mock(
        return_value=httpx.Response(
            200,
            json={
                "results": [
                    {
                        "document_id": "doc1",
                        "error": None,
                    },
                    {
                        "document_id": "doc2",
                        "error": "test error",
                    },
                ]
            },
        )
    )

    group_auth = GroupAuthorizationInput(
        document_ids=["doc1", "doc2"],
        authorized_groups=["group1", "group2"],
        action=GroupAuthorizationActions.ADD,
    )
    result = client.update_group_authorization(index_name="test_index", group_auth_input=group_auth)

    assert route.called
    assert result.results[0].document_id == "doc1"
    assert result.results[0].error is None
    assert result.results[1].document_id == "doc2"
    assert result.results[1].error == "test error"


# Error handling tests
@respx.mock
def test_authentication_error_401(client: CompassClient, respx_mock: MockRouter):
    respx_mock.get("http://test.com/v1/indexes").mock(return_value=httpx.Response(401, json={"error": "Unauthorized"}))

    with pytest.raises(CompassAuthError, match=r"Unauthorized. Please check your bearer token."):
        client.list_indexes()


@respx.mock
def test_client_error_404(client: CompassClient, respx_mock: MockRouter):
    respx_mock.get("http://test.com/v1/indexes/nonexistent").mock(
        return_value=httpx.Response(404, json={"error": "Index not found"})
    )

    with pytest.raises(CompassClientError, match=r'Client error 404: {"error":"Index not found"}'):
        client.get_index_details(index_name="nonexistent")


def test_client_errors_default_to_no_retry_after():
    assert CompassClientError("missing", 404).retry_after is None
    assert CompassClientError(message="missing", code=404).retry_after is None
    assert CompassAuthError("denied", 403).retry_after is None


@pytest.mark.parametrize(
    ("retry_after_header", "expected"),
    [
        ("10", timedelta(seconds=10)),
        (" 0 ", timedelta(0)),
        ("Wed, 21 Oct 2015 07:28:00 GMT", timedelta(0)),
        (None, None),
        ("", None),
        ("soon", None),
        ("-5", None),
        ("1.5", None),
        ("99999999999999999", None),
    ],
    ids=["seconds", "zero", "past_date", "missing", "empty", "text", "negative", "fraction", "too_large"],
)
@respx.mock
def test_client_error_carries_retry_after(
    client: CompassClient,
    respx_mock: MockRouter,
    retry_after_header: str | None,
    expected: timedelta | None,
):
    """A 429's Retry-After reaches the caller as a timedelta, a value that can't be read as None, and no retry."""
    headers = {} if retry_after_header is None else {"Retry-After": retry_after_header}
    route = respx_mock.get("http://test.com/v1/indexes").mock(
        return_value=httpx.Response(429, headers=headers, json={"detail": "busy"})
    )

    with pytest.raises(CompassClientError) as exc_info:
        client.list_indexes(max_retries=3, retry_wait=timedelta(0))

    assert exc_info.value.code == 429
    assert exc_info.value.retry_after == expected
    assert route.call_count == 1


@respx.mock
def test_client_error_reads_retry_after_http_date(client: CompassClient, respx_mock: MockRouter):
    retry_at = datetime.now(timezone.utc) + timedelta(seconds=30)
    respx_mock.post(COUNT_URL).mock(
        return_value=httpx.Response(429, headers={"Retry-After": format_datetime(retry_at, usegmt=True)})
    )

    with pytest.raises(CompassClientError) as exc_info:
        client.count(index_name="test_index")

    retry_after = exc_info.value.retry_after
    assert retry_after is not None
    # The header drops the fraction of a second, and some time passes before it is read.
    assert timedelta(seconds=25) < retry_after <= timedelta(seconds=30)


@respx.mock
def test_auth_error_carries_retry_after(client: CompassClient, respx_mock: MockRouter):
    respx_mock.get("http://test.com/v1/indexes").mock(return_value=httpx.Response(403, headers={"Retry-After": "5"}))

    with pytest.raises(CompassAuthError) as exc_info:
        client.list_indexes()

    assert exc_info.value.retry_after == timedelta(seconds=5)


@respx.mock
def test_server_error_500(client: CompassClient, respx_mock: MockRouter):
    respx_mock.get("http://test.com/v1/indexes").mock(
        return_value=httpx.Response(500, json={"error": "Internal server error"})
    )

    with pytest.raises(CompassError, match=r'Server error 500: {"error":"Internal server error"}'):
        client.list_indexes()


# Test timeout and retry behavior
@respx.mock
def test_timeout_handling(client: CompassClient, respx_mock: MockRouter):
    respx_mock.get("http://test.com/v1/indexes").mock(side_effect=httpx.TimeoutException("Request timeout"))

    with pytest.raises(CompassTimeoutError, match="Timeout error: Request timeout"):
        client.list_indexes()


# Test client initialization and configuration
def test_compass_client_initialization():
    client = CompassClient(index_url="http://test.com")
    assert client.index_url == "http://test.com/"

    # TODO ----- add test for async client -----
    client_with_auth = CompassClient(index_url="http://test.com", bearer_token="test_token")
    assert client_with_auth.index_url == "http://test.com/"
    assert client_with_auth.bearer_token == "test_token"


def test_compass_client_close(client: CompassClient):
    client.close()  # Should not raise an error


# Test search with filters
@respx.mock
def test_search_documents_with_filters(client: CompassClient, respx_mock: MockRouter):
    route = respx_mock.post("http://test.com/v1/indexes/test_index/documents/_search").mock(
        return_value=httpx.Response(
            200,
            json={
                "hits": [
                    {
                        "document_id": "doc1",
                        "score": 0.9,
                        "content": {"department": "engineering"},
                        "path": "doc1.pdf",
                        "parent_document_id": "parent1",
                        "chunks": [],
                    }
                ]
            },
        )
    )

    search_filter = SearchFilter(field="department", type=SearchFilter.FilterType.EQ, value="engineering")
    result = client.search_documents(index_name="test_index", query="test query", top_k=10, filters=[search_filter])

    assert route.called
    payload = json.loads(route.calls.last.request.content)
    assert "filters" in payload
    assert result.hits[0].document_id == "doc1"


@respx.mock
def test_search_documents_with_neq_filter(client: CompassClient, respx_mock: MockRouter):
    route = respx_mock.post("http://test.com/v1/indexes/test_index/documents/_search").mock(
        return_value=httpx.Response(
            200,
            json={
                "hits": [
                    {
                        "document_id": "doc1",
                        "score": 0.9,
                        "content": {"department": "sales"},
                        "path": "doc1.pdf",
                        "parent_document_id": "parent1",
                        "chunks": [],
                    }
                ]
            },
        )
    )

    search_filter = SearchFilter(field="department", type=SearchFilter.FilterType.NEQ, value="engineering")
    result = client.search_documents(index_name="test_index", query="test query", top_k=10, filters=[search_filter])

    assert route.called
    payload = json.loads(route.calls.last.request.content)
    assert payload["filters"] == [{"field": "department", "type": "$neq", "value": "engineering"}]
    assert result.hits[0].document_id == "doc1"


def test_search_filter_neq_serialization():
    search_filter = SearchFilter(field="department", type=SearchFilter.FilterType.NEQ, value="engineering")

    assert search_filter.model_dump(mode="json") == {
        "field": "department",
        "type": "$neq",
        "value": "engineering",
    }


# Test edge cases and validation
@respx.mock
def test_empty_query_search(client: CompassClient, respx_mock: MockRouter):
    route = respx_mock.post("http://test.com/v1/indexes/test_index/documents/_search").mock(
        return_value=httpx.Response(200, json={"hits": []})
    )

    result = client.search_documents(index_name="test_index", query="", top_k=10)

    assert route.called
    assert len(result.hits) == 0


@mock_endpoint(
    "GET",
    "http://test.com/v1/tasks/test_task_id",
    200,
    response_body={
        "task_id": "test_task_id",
        "status": "completed",
        "result": {"key": "value"},
    },
)
def test_get_task_is_valid(client: CompassClient):
    result = client.get_task(task_id="test_task_id")

    assert result["task_id"] == "test_task_id"
    assert result["status"] == "completed"
    assert result["result"] == {"key": "value"}


@respx.mock
def test_get_task_not_found(client: CompassClient, respx_mock: MockRouter):
    respx_mock.get("http://test.com/v1/tasks/nonexistent").mock(
        return_value=httpx.Response(404, json={"error": "Task not found"})
    )

    with pytest.raises(CompassClientError):
        client.get_task(task_id="nonexistent")


def test_get_asset_presigned_urls_success(client: CompassClient, respx_mock: MockRouter):
    from cohere_compass.models.documents import AssetPresignedUrlRequest

    asset_a_uuid = uuid.UUID("12345678-1234-5678-1234-567812345678")
    asset_b_uuid = uuid.UUID("87654321-4321-8765-4321-876543218765")
    respx_mock.post("http://test.com/v1/indexes/test_index/assets/_presigned_urls").mock(
        return_value=httpx.Response(
            200,
            json={
                "asset_urls": [
                    {
                        "document_id": "doc_123",
                        "asset_id": str(asset_a_uuid),
                        "presigned_url": "https://example.com/asset_A?X-Amz-Signature=...",
                    },
                    {
                        "document_id": "doc_456",
                        "asset_id": str(asset_b_uuid),
                        "presigned_url": "https://example.com/asset_B?X-Amz-Signature=...",
                    },
                ]
            },
        ),
    )

    result = client.get_asset_presigned_urls(
        index_name="test_index",
        assets=[
            AssetPresignedUrlRequest(document_id="doc_123", asset_id=asset_a_uuid),
            AssetPresignedUrlRequest(document_id="doc_456", asset_id=asset_b_uuid),
        ],
    )

    assert len(result) == 2
    assert result[0].document_id == "doc_123"
    assert result[0].asset_id == asset_a_uuid
    assert result[0].presigned_url == "https://example.com/asset_A?X-Amz-Signature=..."
    assert result[1].document_id == "doc_456"
    assert result[1].asset_id == asset_b_uuid
    assert result[1].presigned_url == "https://example.com/asset_B?X-Amz-Signature=..."


# ── ParseableDocument model validator tests ──────────────────────────────


def test_parseable_document_with_encoded_bytes():
    doc = ParseableDocument(
        id="doc1",
        filename="test.pdf",
        content_length_bytes=100,
        content_encoded_bytes="dGVzdA==",
        attributes=DocumentAttributes(),
    )
    assert doc.content_encoded_bytes == "dGVzdA=="
    assert doc.file_data_uuid is None


def test_parseable_document_with_file_data_uuid():
    test_uuid = uuid.uuid4()
    doc = ParseableDocument(
        id="doc1",
        filename="test.pdf",
        content_length_bytes=100,
        file_data_uuid=test_uuid,
        attributes=DocumentAttributes(),
    )
    assert doc.file_data_uuid == test_uuid
    assert doc.content_encoded_bytes is None


def test_parseable_document_rejects_both_bytes_and_uuid():
    with pytest.raises(ValidationError, match="Exactly one of"):
        ParseableDocument(
            id="doc1",
            filename="test.pdf",
            content_length_bytes=100,
            content_encoded_bytes="dGVzdA==",
            file_data_uuid=uuid.uuid4(),
            attributes=DocumentAttributes(),
        )


def test_parseable_document_rejects_neither_bytes_nor_uuid():
    with pytest.raises(ValidationError, match="Exactly one of"):
        ParseableDocument(
            id="doc1",
            filename="test.pdf",
            content_length_bytes=100,
            attributes=DocumentAttributes(),
        )


# ── AssetPresignedUrlRequest new optional fields ─────────────────────────


def test_asset_presigned_url_request_with_crop_fields():
    asset_id = uuid.uuid4()
    req = AssetPresignedUrlRequest(
        document_id="doc1",
        asset_id=asset_id,
        x0=10,
        y0=20,
        x1=500,
        y1=800,
    )
    assert req.x0 == 10
    assert req.y0 == 20
    assert req.x1 == 500
    assert req.y1 == 800
    assert req.start_time is None
    assert req.end_time is None


def test_asset_presigned_url_request_with_time_fields():
    asset_id = uuid.uuid4()
    req = AssetPresignedUrlRequest(
        document_id="doc1",
        asset_id=asset_id,
        start_time=1.5,
        end_time=10.0,
    )
    assert req.start_time == 1.5
    assert req.end_time == 10.0
    assert req.x0 is None


def test_asset_presigned_url_request_defaults_none():
    asset_id = uuid.uuid4()
    req = AssetPresignedUrlRequest(document_id="doc1", asset_id=asset_id)
    assert req.x0 is None
    assert req.y0 is None
    assert req.x1 is None
    assert req.y1 is None
    assert req.start_time is None
    assert req.end_time is None


def test_asset_presigned_url_request_crop_bounds_validation():
    with pytest.raises(ValidationError):
        AssetPresignedUrlRequest(
            document_id="doc1",
            asset_id=uuid.uuid4(),
            x0=1001,
        )
    with pytest.raises(ValidationError):
        AssetPresignedUrlRequest(
            document_id="doc1",
            asset_id=uuid.uuid4(),
            start_time=-1.0,
        )


# ── AssetInfo presigned_url null handling ────────────────────────────────


def test_asset_info_null_presigned_url_defaults_to_empty_string():
    asset = AssetInfo.model_validate(
        {
            "asset_type": AssetType.PAGE_IMAGE,
            "content_type": "image/png",
            "presigned_url": None,
        }
    )
    assert asset.presigned_url == ""


def test_asset_info_missing_presigned_url_defaults_to_empty_string():
    asset = AssetInfo.model_validate(
        {
            "asset_type": AssetType.PAGE_IMAGE,
            "content_type": "image/png",
        }
    )
    assert asset.presigned_url == ""


def test_asset_info_with_presigned_url():
    asset = AssetInfo.model_validate(
        {
            "asset_type": AssetType.PAGE_IMAGE,
            "content_type": "image/png",
            "presigned_url": "https://example.com/asset",
        }
    )
    assert asset.presigned_url == "https://example.com/asset"


# ── VisualElement asset_id ───────────────────────────────────────────────


def test_visual_element_carries_asset_id():
    """The visual element repeats its owning asset_id so it sits beside the element's coordinates."""
    element = VisualElement.model_validate(
        {"id": 1, "x0": 72, "y0": 100, "x1": 924, "y1": 215, "asset_id": "b77a2254-c0ae-4005-bad1-fa86ff15675f"}
    )
    assert element.asset_id == "b77a2254-c0ae-4005-bad1-fa86ff15675f"


def test_visual_element_asset_id_defaults_to_none_when_absent():
    """Responses from older servers omit asset_id; the field stays None rather than failing to parse."""
    element = VisualElement.model_validate({"id": 1, "x0": 0, "y0": 0, "x1": 1, "y1": 1})
    assert element.asset_id is None


def test_asset_info_visual_elements_expose_asset_id():
    """asset_id survives when a visual element is parsed as part of an AssetInfo payload."""
    asset = AssetInfo.model_validate(
        {
            "asset_type": AssetType.PAGE_IMAGE,
            "content_type": "image/png",
            "presigned_url": "https://example.com/asset",
            "visual_elements": [
                {"id": 1, "x0": 72, "y0": 100, "x1": 924, "y1": 215, "asset_id": "asset-1"},
            ],
        }
    )
    assert asset.visual_elements is not None
    assert asset.visual_elements[0].asset_id == "asset-1"


# ── Client: upload_document with file_data_uuid ──────────────────────────


@respx.mock
def test_upload_document_via_uuid(client: CompassClient, respx_mock: MockRouter):
    upload_id = uuid.uuid4()
    document_id = "test_document_id"
    file_uuid = uuid.uuid4()

    route = respx_mock.post("http://test.com/v1/indexes/test_index/documents/upload").mock(
        return_value=httpx.Response(200, json={"upload_id": str(upload_id), "document_ids": [document_id]})
    )

    result = client.upload_document_via_uuid(
        index_name="test_index",
        filename="test.pdf",
        file_data_uuid=file_uuid,
        content_type=ContentTypeEnum.ApplicationPdf,
        document_id=document_id,
    )

    assert route.called
    assert result == UploadDocumentsResult(upload_id=upload_id, document_ids=[document_id])

    request_body = json.loads(route.calls.last.request.content)
    doc_payload = request_body["documents"][0]
    assert doc_payload["file_data_uuid"] == str(file_uuid)
    assert doc_payload.get("content_encoded_bytes") is None


# ── Client: get_upload_presigned_url ─────────────────────────────────────


@respx.mock
def test_get_upload_presigned_url(client: CompassClient, respx_mock: MockRouter):
    file_uuid = uuid.uuid4()
    route = respx_mock.post("http://test.com/v1/indexes/test_index/documents/upload/presigned_url").mock(
        return_value=httpx.Response(
            200,
            json={
                "file_data_uuid": str(file_uuid),
                "presigned_url": "https://storage.example.com/upload?sig=xyz",
                "expires_in_seconds": 3600,
                "content_type": "application/pdf",
            },
        )
    )

    result = client.get_upload_presigned_url(
        index_name="test_index",
        content_type=ContentTypeEnum.ApplicationPdf,
        filename="test.pdf",
    )

    assert route.called
    assert result.file_data_uuid == file_uuid
    assert result.presigned_url == "https://storage.example.com/upload?sig=xyz"
    assert result.expires_in_seconds == 3600

    request_body = json.loads(route.calls.last.request.content)
    assert request_body["content_type"] == "application/pdf"


# Retention policy tests


@mock_endpoint(
    "GET",
    "http://test.com/v1/indexes/test_index/retention",
    200,
    response_body={
        "retention_policy": {
            "retention_type": "sliding",
            "ttl_days": 365,
            "grace_period_days": 7,
            "enabled": True,
        }
    },
)
def test_get_retention_policy_unwraps_envelope(client: CompassClient):
    # Regression test for https://github.com/cohere-ai/cohere-compass-sdk/issues/204:
    # the server wraps the policy under a `retention_policy` key, which used to
    # raise a pydantic ValidationError.
    policy = client.get_retention_policy(index_name="test_index")

    assert policy == RetentionPolicy(
        retention_type=RetentionType.Sliding,
        ttl_days=365,
        grace_period_days=7,
        enabled=True,
    )


@mock_endpoint(
    "GET",
    "http://test.com/v1/indexes/test_index/retention",
    200,
    response_body={"retention_policy": None},
)
def test_get_retention_policy_returns_none_when_envelope_null(client: CompassClient):
    assert client.get_retention_policy(index_name="test_index") is None


@mock_endpoint(
    "GET",
    "http://test.com/v1/indexes/test_index/retention",
    200,
    response_body=None,
)
def test_get_retention_policy_returns_none_when_body_empty(client: CompassClient):
    assert client.get_retention_policy(index_name="test_index") is None


@mock_endpoint(
    "PUT",
    "http://test.com/v1/indexes/test_index/retention",
    200,
    expected_request_body={
        "retention_type": "fixed",
        "ttl_days": 30,
        "grace_period_days": 7,
        "enabled": True,
    },
)
def test_set_retention_policy_sends_correct_body(client: CompassClient):
    client.set_retention_policy(
        index_name="test_index",
        retention_policy=RetentionPolicy(
            retention_type=RetentionType.Fixed,
            ttl_days=30,
        ),
    )


@mock_endpoint(
    "DELETE",
    "http://test.com/v1/indexes/test_index/retention",
    200,
)
def test_delete_retention_policy_sends_request(client: CompassClient):
    client.delete_retention_policy(index_name="test_index")


# ── Synchronizers ────────────────────────────────────────────────────

_SYNCHRONIZER_BODY = {
    "name": "test_sync",
    "index_name": "test_index",
    "credential_bundle_id": "user-default",
    "credential_bundle_user_id": "alice",
    "data_origin_id": "sharepoint",
    "data_selector": None,
    "atlas_data_connection_id": "conn-1",
    "auth_status": "authenticated",
    "created_at": "2024-01-27T10:14:00Z",
    "updated_at": "2024-01-27T10:14:00Z",
}


@mock_endpoint(
    "GET",
    "http://test.com/v1/synchronizers/data-origins",
    200,
    response_body={
        "data_origins": [
            {"id": "sharepoint", "name": "SharePoint", "description": "", "uri": None},
            {"id": "onedrive", "name": "OneDrive"},
        ]
    },
)
def test_list_data_origins(client: CompassClient):
    result = client.list_data_origins()
    assert result.data_origins == [
        DataOrigin(id="sharepoint", name="SharePoint"),
        DataOrigin(id="onedrive", name="OneDrive"),
    ]


@mock_endpoint(
    "PUT",
    "http://test.com/v1/indexes/test_index/synchronizers/test_sync",
    200,
    response_body=_SYNCHRONIZER_BODY,
    expected_request_body={
        "data_origin_id": "sharepoint",
        "credential_bundle_id": "user-default",
    },
)
def test_upsert_synchronizer_sends_correct_body(client: CompassClient):
    result = client.upsert_synchronizer(
        index_name="test_index",
        synchronizer_name="test_sync",
        synchronizer=UpsertSynchronizerRequest(data_origin_id="sharepoint"),
    )
    assert isinstance(result, SynchronizerResponse)
    assert result.name == "test_sync"
    assert result.auth_status == "authenticated"


@mock_endpoint(
    "PUT",
    "http://test.com/v1/indexes/test_index/synchronizers/test_sync",
    200,
    response_body=_SYNCHRONIZER_BODY,
    expected_request_body={
        "data_origin_id": "sharepoint",
        "credential_bundle_id": "team",
        "data_selector": {"include_selector": {"patterns": ["docs/**"]}},
    },
)
def test_upsert_synchronizer_with_selector_and_bundle(client: CompassClient):
    client.upsert_synchronizer(
        index_name="test_index",
        synchronizer_name="test_sync",
        synchronizer=UpsertSynchronizerRequest(
            data_origin_id="sharepoint",
            credential_bundle_id="team",
            data_selector=DataSelector(include_selector=Selector(patterns=["docs/**"])),
        ),
    )


@respx.mock
def test_upsert_synchronizer_with_invalid_name(client: CompassClient, respx_mock: MockRouter):
    with pytest.raises(ValueError) as exc_info:
        client.upsert_synchronizer(
            index_name="test_index",
            synchronizer_name="has/slashes",
            synchronizer=UpsertSynchronizerRequest(data_origin_id="sharepoint"),
        )
    assert "Invalid synchronizer name" in str(exc_info.value)


@mock_endpoint(
    "GET",
    "http://test.com/v1/indexes/test_index/synchronizers/test_sync",
    200,
    response_body=_SYNCHRONIZER_BODY,
)
def test_get_synchronizer(client: CompassClient):
    result = client.get_synchronizer(index_name="test_index", synchronizer_name="test_sync")
    assert result.name == "test_sync"
    assert result.credential_bundle_user_id == "alice"


@mock_endpoint(
    "GET",
    "http://test.com/v1/indexes/test_index/synchronizers",
    200,
    response_body={"synchronizers": [_SYNCHRONIZER_BODY]},
)
def test_list_synchronizers(client: CompassClient):
    result = client.list_synchronizers(index_name="test_index")
    assert len(result.synchronizers) == 1
    assert result.synchronizers[0].name == "test_sync"


@mock_endpoint(
    "DELETE",
    "http://test.com/v1/indexes/test_index/synchronizers/test_sync",
    204,
)
def test_delete_synchronizer(client: CompassClient):
    client.delete_synchronizer(index_name="test_index", synchronizer_name="test_sync")


@mock_endpoint(
    "POST",
    "http://test.com/v1/indexes/test_index/synchronizers/test_sync/tree",
    200,
    response_body={
        "tree_entries": [
            {"display_name": "Docs", "selector_path": "/docs", "type": "folder"},
        ],
        "page_token": "next",
    },
    expected_request_body={"depth": 1, "page_size": 0, "page_token": ""},
)
def test_get_synchronizer_tree(client: CompassClient):
    result = client.get_synchronizer_tree(
        index_name="test_index",
        synchronizer_name="test_sync",
        tree_request=TreeRequest(depth=1),
    )
    assert result.page_token == "next"
    assert result.tree_entries[0].display_name == "Docs"


@mock_endpoint(
    "GET",
    "http://test.com/v1/indexes/test_index/synchronizers/test_sync/oauth/auth",
    200,
    response_body={"auth_url": "https://idp.example.com/authorize?x=1"},
)
def test_get_synchronizer_oauth_url(client: CompassClient):
    result = client.get_synchronizer_oauth_url(index_name="test_index", synchronizer_name="test_sync")
    assert result.auth_url == "https://idp.example.com/authorize?x=1"


@respx.mock
def test_start_sync(client: CompassClient, respx_mock: MockRouter):
    route = respx_mock.post("http://test.com/v1/indexes/test_index/synchronizers/test_sync/sync").mock(
        return_value=httpx.Response(200, json=_SYNCHRONIZER_BODY)
    )
    result = client.start_sync(index_name="test_index", synchronizer_name="test_sync")
    assert result.name == "test_sync"
    assert route.calls.last.request.content == b""


@mock_endpoint(
    "POST",
    "http://test.com/v1/indexes/test_index/synchronizers/test_sync/sync",
    200,
    response_body=_SYNCHRONIZER_BODY,
    expected_request_body={"redrive_unprocessable": True},
)
def test_start_sync_redrive_unprocessable(client: CompassClient):
    result = client.start_sync(
        index_name="test_index",
        synchronizer_name="test_sync",
        redrive_unprocessable=True,
    )
    assert result.name == "test_sync"


@mock_endpoint(
    "GET",
    "http://test.com/v1/indexes/test_index/synchronizers/test_sync/sync",
    200,
    response_body={
        "sync_status": {
            "total_count": 10,
            "done_count": 7,
            "failed_items": [],
            "last_sync_time": "2024-01-27T10:14:00Z",
            "last_sync_state": "running",
        }
    },
)
def test_get_sync_status(client: CompassClient):
    result = client.get_sync_status(index_name="test_index", synchronizer_name="test_sync")
    assert result.sync_status is not None
    assert result.sync_status.total_count == 10
    assert result.sync_status.done_count == 7


@mock_endpoint(
    "GET",
    "http://test.com/v1/indexes/test_index/synchronizers/test_sync/sync/latest-job",
    200,
    response_body={"latest_sync_job": {"id": "job-1", "state": "running"}},
)
def test_get_latest_sync_job(client: CompassClient):
    result = client.get_latest_sync_job(index_name="test_index", synchronizer_name="test_sync")
    assert result.latest_sync_job == {"id": "job-1", "state": "running"}


@mock_endpoint(
    "POST",
    "http://test.com/v1/indexes/test_index/synchronizers/test_sync/cancel",
    200,
    response_body=_SYNCHRONIZER_BODY,
)
def test_cancel_sync(client: CompassClient):
    result = client.cancel_sync(index_name="test_index", synchronizer_name="test_sync")
    assert result.name == "test_sync"


@respx.mock
def test_upsert_synchronizer_409_propagated_to_caller(client: CompassClient, respx_mock: MockRouter):
    respx_mock.put("http://test.com/v1/indexes/test_index/synchronizers/test_sync").mock(
        return_value=httpx.Response(409, json={"error": "data_origin_id cannot change"})
    )
    with pytest.raises(CompassError):
        client.upsert_synchronizer(
            index_name="test_index",
            synchronizer_name="test_sync",
            synchronizer=UpsertSynchronizerRequest(data_origin_id="onedrive"),
        )


_PERMIT = GovernancePermit(permit_id=uuid.UUID(int=1), rule="visible")
_CHANGE = GovernanceChange(id=uuid.UUID(int=37), resource="file:d", number=37, instruction_hash="a" * 64)
_STEP = GovernanceStep(actor="recovery-token", change=_CHANGE, phase="apply")
_GOVERNED: dict[str, Callable[[CompassClient, Any], Any]] = {
    "search_documents": lambda c, p: c.search_documents(index_name="i", query="q", permit=p),
    "search_chunks": lambda c, p: c.search_chunks(index_name="i", query="q", permit=p),
    "direct_search": lambda c, p: c.direct_search(index_name="i", query={}, permit=p),
    "direct_search_scroll": lambda c, p: c.direct_search_scroll(index_name="i", scroll_id="s", permit=p),
    "count": lambda c, p: c.count(index_name="i", permit=p),
    "get_document": lambda c, p: c.get_document(index_name="i", document_id="d", permit=p),
    "get_document_asset": lambda c, p: c.get_document_asset(index_name="i", document_id="d", asset_id="a", permit=p),
    "get_visual_element": lambda c, p: c.get_visual_element(
        index_name="i", document_id="d", asset_id="a", x0=0, y0=0, x1=1, y1=1, permit=p
    ),
    "get_media_clip": lambda c, p: c.get_media_clip(
        index_name="i", document_id="d", asset_id="a", start_time=0, end_time=1, permit=p
    ),
    "insert_docs": lambda c, w: c.insert_docs(index_name="i", docs=iter([CompassDocument()]), governance=w),
    "upload_document": lambda c, w: c.upload_document(
        index_name="i", filename="f.txt", filebytes=b"x", document_id="d", governance=w
    ),
    "upload_document_via_uuid": lambda c, w: c.upload_document_via_uuid(
        index_name="i", filename="f.txt", file_data_uuid=uuid.uuid4(), document_id="d", governance=w
    ),
}


@pytest.mark.parametrize(
    ("call", "governance"),
    [(name, None) for name in _GOVERNED]
    + [(name, _CHANGE if name.startswith(("insert", "upload")) else _PERMIT) for name in _GOVERNED],
)
@respx.mock
def test_governance(
    client: CompassClient,
    respx_mock: MockRouter,
    call: str,
    governance: GovernancePermit | GovernanceChange | None,
):
    route = respx_mock.route().mock(return_value=httpx.Response(400))
    with pytest.raises(CompassError):
        _GOVERNED[call](client, governance)
    request = route.calls.last.request
    if request.method == "GET":
        query = {k: v for k, v in request.url.params.items() if k.startswith("permit")}
        assert query == ({"permit_id": str(_PERMIT.permit_id), "permit_rule": "visible"} if governance else {})
    else:
        body = json.loads(request.content)
        assert body.get("governance") == (governance.model_dump(mode="json", exclude_none=True) if governance else None)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        (None, None),
        ("id", str(uuid.UUID(int=38))),
        ("resource", "file:other"),
        ("number", 38),
        ("instruction_hash", "b" * 64),
        ("phase", "publish"),
        ("copies", 0),
        ("change", None),
    ],
)
@respx.mock
def test_set_document_governance(client: CompassClient, respx_mock: MockRouter, field: str | None, value: Any):
    body: dict[str, Any] = {"change": _CHANGE.model_dump(mode="json"), "phase": "apply", "copies": 2}
    if field:
        (body if field in body else body["change"])[field] = value
    route = respx_mock.post("http://test.com/v1/indexes/i/documents/d/_change").mock(
        return_value=httpx.Response(200, json=body)
    )
    if field:
        with pytest.raises(ValueError):
            client.set_document_governance(index_name="i", document_id="d", governance=_STEP)
    else:
        receipt = client.set_document_governance(index_name="i", document_id="d", governance=_STEP)
        assert receipt.change == _CHANGE and receipt.phase == "apply" and receipt.copies == 2
    assert json.loads(route.calls.last.request.content) == _STEP.model_dump(mode="json")


@respx.mock
def test_set_document_governance_requires_change_before_request(client: CompassClient, respx_mock: MockRouter):
    route = respx_mock.route().mock(return_value=httpx.Response(200, json={}))
    with pytest.raises(ValidationError):
        client.set_document_governance(index_name="i", document_id="d", governance=cast(GovernanceStep, _CHANGE))
    assert not route.called
