import asyncio
import logging
from contextlib import asynccontextmanager
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request as UrlRequest
from urllib.request import urlopen

from packaging.utils import canonicalize_name
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import PlainTextResponse, RedirectResponse, Response
from starlette.routing import Mount, Route
from starlette.staticfiles import StaticFiles
from starlette.status import HTTP_403_FORBIDDEN, HTTP_404_NOT_FOUND

from .config import (
    BASE_DIR,
    CACHE_FILE,
    FILES_DIR,
    INDEX_UPDATED_HOOK_TIMEOUT,
    INDEX_UPDATED_HOOK_URL,
    PICOCSS_URL,
    SUBINDEXES_ENABLED,
)
from .database import Database
from .dist_scanner import FileWatcher, ProjectFileReader, group_by_version
from .endpoint_utils import (
    ProblemDetailsException,
    ResponseHeaders,
    get_response,
    handle_conditional_request,
    handle_problem_details_error,
)
from .static_files_gen import StaticFilesDirGenerator
from .templates import TemplateResponse
from .uploader import legacy_upload

logger = logging.getLogger(__name__)
static_files = StaticFilesDirGenerator(directory=FILES_DIR)
response_headers = ResponseHeaders(
    {
        "Cache-Control": "max-age=60, public",
        "Vary": "Accept, Accept-Encoding",
    }
)


if not logging.root.hasHandlers():  # pragma: no cover
    logging.basicConfig(
        level=logging.WARNING,
        handlers=logging.getLogger("uvicorn").handlers or None,
    )
    logging.getLogger(__package__).setLevel(logging.INFO)


async def simple_index(request: Request) -> Response:
    handle_conditional_request(request.headers, response_headers)
    index: str = request.path_params.get("index", "")
    database: Database = request.state.database

    if index and not SUBINDEXES_ENABLED:
        raise ProblemDetailsException("Sub-index API disabled", HTTP_403_FORBIDDEN)

    project_list = await database.get_project_list(index)
    if not project_list.projects:
        raise ProblemDetailsException("Project index not found", HTTP_404_NOT_FOUND)

    return get_response(request, response_headers, project_list, "simple_index.html")


async def simple_detail(request: Request) -> Response:
    handle_conditional_request(request.headers, response_headers)
    index: str = request.path_params.get("index", "")
    project_raw: str = request.path_params["project"]
    database: Database = request.state.database

    if index and not SUBINDEXES_ENABLED:
        raise ProblemDetailsException("Sub-index API disabled", HTTP_403_FORBIDDEN)

    project = canonicalize_name(project_raw)
    if project_raw != project:
        url = request.url.path.replace(project_raw, project)
        return RedirectResponse(url, status_code=301)

    project_details = await database.get_project_detail(project, index)
    if not project_details.files:
        raise ProblemDetailsException("Project not found", HTTP_404_NOT_FOUND)
    for project_file in project_details.files:
        project_file.url = str(request.url_for("files", path=project_file.url))

    return get_response(request, response_headers, project_details, "simple_detail.html")


async def ping(request: Request) -> PlainTextResponse:
    return PlainTextResponse("", headers={"Cache-Control": "no-store"})


async def web_index(request: Request) -> Response:
    handle_conditional_request(request.headers, response_headers)
    index: str = request.path_params.get("index", "")
    database: Database = request.state.database

    project_list = await database.get_project_list(index)
    if not project_list.projects:
        raise ProblemDetailsException("Project index not found", HTTP_404_NOT_FOUND)

    stats_per_index = database.stats_per_index()

    simple_api_url = (
        request.url_for("simple_index", index=index) if index else request.url_for("simple_index_root")
    )
    context = {
        "picocss_url": PICOCSS_URL,
        "root": {"href": request.url_for("web_index_root")},
        "index": {
            "name": index,
            "stats": stats_per_index[index],
            "projects": project_list.projects,
            "simple_api": simple_api_url,
        },
        "stats_per_index": stats_per_index,
    }
    return TemplateResponse(request, "web_index.html", context=context, headers=response_headers)


async def web_project(request: Request) -> Response:
    handle_conditional_request(request.headers, response_headers)
    index: str = request.path_params.get("index", "")
    project_raw: str = request.path_params["project"]
    database: Database = request.state.database

    project = canonicalize_name(project_raw)
    if project_raw != project:
        url = request.url.path.replace(project_raw, project)
        return RedirectResponse(url, status_code=301)

    project_details = await database.get_project_detail(project, index)
    if not project_details.files:
        raise ProblemDetailsException("Project not found", HTTP_404_NOT_FOUND)
    for project_file in project_details.files:
        project_file.url = str(request.url_for("files", path=project_file.url))

    index_href = request.url_for("web_index", index=index) if index else request.url_for("web_index_root")
    context = {
        "picocss_url": PICOCSS_URL,
        "root": {"href": request.url_for("web_index_root")},
        "index": ({"name": index, "href": index_href}),
        "project": project_details,
        "project_files_per_version": group_by_version(project_details.files),
    }
    return TemplateResponse(request, "web_project.html", context=context, headers=response_headers)


@asynccontextmanager
async def lifespan(app: Starlette):
    CACHE_FILE.parent.mkdir(exist_ok=True, parents=True)

    await _handle_file_change({CACHE_FILE, BASE_DIR}, enable_hook=False)
    watch = FileWatcher(BASE_DIR, _handle_file_change)
    watch.ignore = {
        static_files.directory,
        CACHE_FILE.with_name(CACHE_FILE.name + "-journal"),
    }
    watch.ignore_globs = ["*.part"]

    with Database(CACHE_FILE, read_only=False) as database:
        database.run_migrations()

    with Database(CACHE_FILE) as database:
        yield {"database": database}


async def _handle_file_change(files: set[Path], *, enable_hook: bool = True) -> None:
    if files and files != {CACHE_FILE}:
        logger.info("Updating database")
        with Database(CACHE_FILE, read_only=False) as database:
            reader = ProjectFileReader(BASE_DIR, ignore_dirs={static_files.directory})
            await database.update(reader, static_files)
        logger.info("Completed database update")

    if CACHE_FILE in files:
        logger.info("Updating response headers after database update")
        has_changed = response_headers.update_changed(CACHE_FILE.stat().st_mtime)
        if enable_hook and has_changed:
            await _index_updated_hook()


async def _index_updated_hook() -> None:
    if not INDEX_UPDATED_HOOK_URL:
        return

    def run() -> None:
        request = UrlRequest(INDEX_UPDATED_HOOK_URL, method="PURGE")
        try:
            with urlopen(request, timeout=INDEX_UPDATED_HOOK_TIMEOUT):
                pass
        except HTTPError as e:
            if e.code not in {404, 412}:
                raise
            e.close()

    try:
        await asyncio.to_thread(run)
    except Exception as e:  # noqa: BLE001
        logger.warning("Index updated hook: error=%s", e)
    else:
        logger.info("Index updated hook called successfully")


routes = [
    # api
    Route("/simple/", endpoint=simple_index, name="simple_index_root"),
    Route("/simple/{project}/", endpoint=simple_detail),
    Route("/{index:path}/simple/", endpoint=simple_index, name="simple_index"),
    Route("/{index:path}/simple/{project}/", endpoint=simple_detail),
    # web
    Route("/", endpoint=web_index, name="web_index_root"),
    Route("/project/{project}/", endpoint=web_project),
    Route("/{index:path}/project/{project}/", endpoint=web_project),
    Route("/{index:path}/", endpoint=web_index, name="web_index"),
    # upload
    Route("/legacy/", endpoint=legacy_upload, methods=["POST"]),
    # files
    Mount("/files", StaticFiles(directory=static_files.directory, follow_symlink=True), name="files"),
    # internal
    Route("/ping", endpoint=ping),
]

app = Starlette(
    routes=routes,
    lifespan=lifespan,
    exception_handlers={ProblemDetailsException: handle_problem_details_error},
)
