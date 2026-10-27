from collections.abc import Mapping
from dataclasses import dataclass
from email.utils import formatdate, parsedate
from enum import StrEnum
from functools import lru_cache
from hashlib import md5
from typing import Self

import msgspec
from starlette.datastructures import Headers, MutableHeaders
from starlette.exceptions import HTTPException
from starlette.requests import Request
from starlette.responses import PlainTextResponse, Response
from starlette.status import (
    HTTP_304_NOT_MODIFIED,
    HTTP_406_NOT_ACCEPTABLE,
    HTTP_412_PRECONDITION_FAILED,
)

from .config import PICOCSS_URL
from .models import ProblemDetails
from .templates import TemplateResponse


class MediaType(StrEnum):
    JSON_V1 = "application/vnd.pypi.simple.v1+json"
    HTML_V1 = "application/vnd.pypi.simple.v1+html"

    TEXT_HTML = "text/html"
    TEXT_PLAIN = "text/plain"

    JSON_LATEST = "application/vnd.pypi.simple.latest+json"
    HTML_LATEST = "application/vnd.pypi.simple.latest+html"

    JSON_PROBLEM = "application/problem+json"


_ACCEPTABLE: dict[str, MediaType] = {
    MediaType.JSON_LATEST: MediaType.JSON_V1,
    MediaType.JSON_V1: MediaType.JSON_V1,
    MediaType.HTML_LATEST: MediaType.HTML_V1,
    MediaType.HTML_V1: MediaType.HTML_V1,
    MediaType.TEXT_HTML: MediaType.TEXT_HTML,
    "text/*": MediaType.TEXT_HTML,
    "*/*": MediaType.TEXT_HTML,
}


@dataclass(frozen=True, slots=True)
class ETag:
    value: str
    weak: bool = True

    @classmethod
    def from_header(cls, tag: str) -> Self | None:
        value = tag.strip()
        is_weak = value.startswith("W/")
        if is_weak:
            value = value.removeprefix("W/").strip()
        if len(value) < 2 or not value.startswith('"') or not value.endswith('"'):
            return None
        return cls(value, weak=is_weak)

    def __str__(self) -> str:
        return f"W/{self.value}" if self.weak else self.value

    def matches(self, other: Self, *, weak: bool = True) -> bool:
        if not weak and (self.weak or other.weak):
            return False
        return self.value == other.value


def _parse_accept_entry(value: str) -> tuple[float, int, str]:
    type_, _, q_factor = value.strip().partition(";q=")
    try:
        priority = max(0.0, min(1.0, float(q_factor)))
    except Exception:  # noqa: BLE001
        priority = 1.0
    specificity = 0 if type_ == "*/*" else 1 if type_.endswith("/*") else 0
    return priority, specificity, type_


@lru_cache
def get_response_media_type(accept_header: str | None, raise_error: bool = True) -> MediaType:
    """https://packaging.python.org/en/latest/specifications/simple-repository-api/#version-format-selection"""
    accepts = [_parse_accept_entry(mt) for mt in (accept_header or "*/*").split(",")]
    for *_, accept in sorted(accepts, reverse=True):
        if media_type := _ACCEPTABLE.get(accept):
            return media_type
    if raise_error:
        raise ProblemDetailsException("No acceptable media type found", HTTP_406_NOT_ACCEPTABLE)
    return MediaType.TEXT_PLAIN


class ResponseHeaders(MutableHeaders):
    def update_changed(self, mtime: float) -> bool:
        self["last-modified"] = formatdate(mtime, usegmt=True)
        etag_before = self.get("etag")
        etag = ETag(f'"{md5(str(mtime).encode(), usedforsecurity=False).hexdigest()}"')
        self["etag"] = str(etag)
        return self["etag"] == etag_before


def _parse_etags(value: str) -> tuple[bool, list[ETag]]:
    has_wildcard = False
    tags: list[ETag] = []
    for raw_tag in value.split(","):
        tag = raw_tag.strip()
        if tag == "*":
            has_wildcard = True
            continue
        if parsed := ETag.from_header(tag):
            tags.append(parsed)
    return has_wildcard, tags


def handle_conditional_request(request_headers: Headers, response_headers: Headers) -> None:
    current_etag = ETag.from_header(response_headers["etag"])
    assert current_etag is not None

    try:
        has_wildcard, match_etags = _parse_etags(request_headers["if-match"])
        if not has_wildcard and not any(tag.matches(current_etag, weak=False) for tag in match_etags):
            raise HTTPException(HTTP_412_PRECONDITION_FAILED, headers=response_headers)
    except KeyError:
        pass

    try:
        has_wildcard, none_match_etags = _parse_etags(request_headers["if-none-match"])
        if has_wildcard or any(tag.matches(current_etag) for tag in none_match_etags):
            raise HTTPException(HTTP_304_NOT_MODIFIED, headers=response_headers)
        return
    except KeyError:
        pass

    try:
        if_modified_since = parsedate(request_headers["if-modified-since"])
        latest_upload = parsedate(response_headers["last-modified"])
        if if_modified_since is not None and latest_upload is not None and if_modified_since >= latest_upload:
            raise HTTPException(HTTP_304_NOT_MODIFIED, headers=response_headers)
    except KeyError:
        pass


def get_response(
    request: Request,
    headers: Mapping[str, str],
    model: msgspec.Struct,
    template: str,
) -> Response:
    media_type = get_response_media_type(request.headers.get("accept"))
    if media_type.endswith("html"):
        return TemplateResponse(
            request,
            template,
            context={"model": model},
            headers=headers,
            media_type=media_type,
        )
    return Response(
        msgspec.json.encode(model),
        headers=headers,
        media_type=MediaType.JSON_V1,
    )


class ProblemDetailsException(Exception):
    def __init__(
        self,
        title: str,
        status: int,
        *,
        type: str | None = None,
        detail: str | None = None,
        instance: str | None = None,
    ) -> None:
        self.type = type
        self.status = status
        self.title = title
        self.detail = detail
        self.instance = instance


async def handle_problem_details_error(request: Request, exc: Exception) -> Response:
    if not isinstance(exc, ProblemDetailsException):
        return Response("Internal Server Error", 500)

    match get_response_media_type(request.headers.get("accept"), raise_error=False):
        case MediaType.TEXT_HTML:
            return TemplateResponse(
                request,
                "web_error.html",
                context={
                    "picocss_url": PICOCSS_URL,
                    "root": {"href": request.url_for("web_index_root")},
                    "details": exc,
                },
                status_code=exc.status or 500,
            )

        case MediaType.TEXT_PLAIN:
            return PlainTextResponse(exc.title, exc.status)

    details = ProblemDetails(
        type=exc.type,
        status=exc.status if exc.status and 400 <= exc.status <= 600 else None,
        title=exc.title,
        detail=exc.detail,
        instance=exc.instance,
    )

    return Response(
        msgspec.json.encode(details),
        status_code=exc.status or 500,
        media_type=MediaType.JSON_PROBLEM,
    )
