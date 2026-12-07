import json
import os
import bz2
import gzip
import lzma
from typing import List, Optional, Tuple
import re
import shutil
from datetime import datetime, timezone
import email.utils
import contextlib
import math
import tempfile
import time
from urllib.parse import urljoin, urlparse

import requests
from SPARQLWrapper import JSON, SPARQLWrapper
from tqdm import tqdm

from databusclient.version import __version__

from databusclient.api.utils import (
    fetch_databus_jsonld,
    get_databus_id_parts_from_file_url,
    compute_sha256_and_length,
)
from databusclient.filehandling.format import (
    convert_file,
    get_converted_filename,
    normalize_format,
    get_format_class,
    detect_format_from_filename,
    FORMAT_TO_EXTENSION,
)

# Compression format mappings
COMPRESSION_EXTENSIONS = {
    "bz2": ".bz2",
    "gz": ".gz",
    "xz": ".xz",
}

COMPRESSION_MODULES = {
    "bz2": bz2,
    "gz": gzip,
    "xz": lzma,
}

DEFAULT_MAX_RETRIES = 3
DEFAULT_RETRY_BACKOFF_BASE = 1.0
MAX_RETRY_DELAY = 60.0
RETRYABLE_STATUS_CODES = frozenset({408, 429, 500, 502, 503, 504})

DEFAULT_USER_AGENT = (
    f"databus-python-client/{__version__} "
    "(https://github.com/dbpedia/databus-python-client)"
)

GRAPH_MODES = {"download-url"}


def _get_download_directory(url: str, localDir: str | None) -> str:
    """Return the local Databus-layout directory for a file URL."""
    _host, account, group, artifact, version, file = get_databus_id_parts_from_file_url(
        url
    )
    base_dir = localDir if localDir is not None else os.getcwd()

    if all([account, group, artifact, version, file]):
        return os.path.join(base_dir, account, group, artifact, version)

    return base_dir


def _validate_graph_mode(graph_mode: str | None) -> None:
    if graph_mode is not None and graph_mode not in GRAPH_MODES:
        raise ValueError(
            f"Unsupported graph mode: {graph_mode}. "
            f"Supported graph modes: {sorted(GRAPH_MODES)}"
        )


def _write_graph_sidecars(
    final_file_paths: list[str],
    source_url: str,
    graph_mode: str | None,
) -> None:
    """Write optional graph sidecars for final dataset outputs.

    Existing downloads may be reused or transformed by the caller, but once a
    final output is considered successfully produced in graph mode, its sidecar
    must exist and point back to the source download URL.
    """
    if graph_mode is None:
        return

    if graph_mode == "download-url":
        for final_file_path in final_file_paths:
            with open(f"{final_file_path}.graph", "w", encoding="utf-8") as f:
                f.write(source_url)


def _collect_files(directory: str) -> list[str]:
    return sorted(
        os.path.join(root, filename)
        for root, _dirs, filenames in os.walk(directory)
        for filename in filenames
        if not filename.endswith(".graph")
    )


def _detect_compression_format(filename: str) -> Optional[str]:
    """Detect compression format from file extension.

    Args:
        filename: Name of the file.

    Returns:
        Compression format string ('bz2', 'gz', 'xz') or None if not compressed.
    """
    filename_lower = filename.lower()
    for fmt, ext in COMPRESSION_EXTENSIONS.items():
        if filename_lower.endswith(ext):
            return fmt
    return None


def _should_convert_compression(
    filename: str, compression: Optional[str]
) -> Tuple[bool, Optional[str]]:
    """Determine if a file should have its compression format converted or compressed.

    Source compression is detected automatically from the file extension.
    If compression='none', compressed files are decompressed and saved without
    any compression. If the file is already uncompressed and compression='none',
    nothing is done.
    If the file is uncompressed and a target compression is specified,
    it will be compressed to the target format (source_format returned as None).

    Args:
        filename: Name of the file.
        compression: Target compression format ('bz2', 'gz', 'xz', 'none') or None.

    Returns:
        Tuple of (should_convert: bool, source_format: Optional[str]).
        source_format is None when the input file is uncompressed.
    """
    if not compression:
        return False, None

    source_format = _detect_compression_format(filename)

    # 'none' means decompress — only meaningful if file is compressed
    if compression.lower() == "none":
        if source_format is None:
            # Already uncompressed, nothing to do
            return False, None
        return True, source_format

    # If file is not compressed, compress it to the target format
    if source_format is None:
        return True, None

    # If source and target are the same, skip conversion
    if source_format == compression:
        return False, None

    return True, source_format


def _get_converted_filename(
    filename: str, source_format: str, target_format: str
) -> str:
    """Generate the new filename after compression format conversion.

    Args:
        filename: Original filename.
        source_format: Source compression format ('bz2', 'gz', 'xz').
        target_format: Target compression format ('bz2', 'gz', 'xz') or 'none'
                       to decompress without recompressing.

    Returns:
        New filename with updated extension. If target_format is 'none',
        the compression extension is stripped and nothing is added.
    """
    source_ext = COMPRESSION_EXTENSIONS[source_format]

    # 'none' means decompress — strip compression extension, add nothing
    if target_format.lower() == "none":
        if filename.lower().endswith(source_ext):
            return filename[: -len(source_ext)]
        return filename

    target_ext = COMPRESSION_EXTENSIONS[target_format]

    # Handle case-insensitive extension matching
    if filename.lower().endswith(source_ext):
        return filename[: -len(source_ext)] + target_ext
    return filename + target_ext


def _convert_compression_format(
    source_file: str, target_file: str, source_format: str, target_format: str
) -> None:
    """Convert or decompress a compressed file.

    Handles two cases:
    - target_format is 'none': decompress source_file to target_file without recompressing.
    - target_format is a compression format: decompress then recompress to target format.

    Args:
        source_file: Path to source compressed file.
        target_file: Path to target file.
        source_format: Source compression format ('bz2', 'gz', 'xz').
        target_format: Target compression format ('bz2', 'gz', 'xz') or 'none' to decompress only.

    Raises:
        ValueError: If source_format is not supported.
        RuntimeError: If the operation fails.
    """
    if source_format not in COMPRESSION_MODULES:
        raise ValueError(
            f"Unsupported source compression format: {source_format}. "
            f"Supported formats: {list(COMPRESSION_MODULES.keys())}"
        )

    source_module = COMPRESSION_MODULES[source_format]

    # Decompression-only path: target_format == 'none'
    if target_format.lower() == "none":
        print(f"Decompressing {os.path.basename(source_file)} -> {os.path.basename(target_file)}")
        try:
            with source_module.open(source_file, "rb") as sf:
                with open(target_file, "wb") as tf:
                    shutil.copyfileobj(sf, tf)
            os.remove(source_file)
            print(f"Decompression complete: {os.path.basename(target_file)}")
        except Exception as e:
            if os.path.exists(target_file):
                os.remove(target_file)
            raise RuntimeError(f"Decompression failed: {e}")
        return

    if target_format not in COMPRESSION_MODULES:
        raise ValueError(
            f"Unsupported target compression format: {target_format}. "
            f"Supported formats: {list(COMPRESSION_MODULES.keys())}"
        )

    target_module = COMPRESSION_MODULES[target_format]

    print(
        f"Converting {source_format} → {target_format}: {os.path.basename(source_file)}"
    )

    chunk_size = 8192

    try:
        with source_module.open(source_file, "rb") as sf:
            with target_module.open(target_file, "wb") as tf:
                while True:
                    chunk = sf.read(chunk_size)
                    if not chunk:
                        break
                    tf.write(chunk)

        # Remove the original file after successful conversion
        os.remove(source_file)
        print(f"Conversion complete: {os.path.basename(target_file)}")
    except Exception as e:
        # If conversion fails, ensure the partial target file is removed
        if os.path.exists(target_file):
            os.remove(target_file)
        raise RuntimeError(f"Compression conversion failed: {e}")


def get_expected_checksum(databusURI: str, databus_key: str) -> str | None:
    expected = None

    host, account, group, artifact, version, file = get_databus_id_parts_from_file_url(
        databusURI
    )

    try:
        if version is not None:
            version_uri = f"https://{host}/{account}/{group}/{artifact}/{version}"
            json_str = fetch_databus_jsonld(version_uri, databus_key=databus_key)
            checks = _extract_checksums_from_jsonld(json_str)
            expected = checks.get(databusURI) or checks.get(
                "https://" + databusURI.removeprefix("http://").removeprefix("https://")
            )
    except Exception as e:
        print(f"WARNING: Could not fetch checksum for single file: {e}")

    return expected


# compiled regex for SHA-256 hex strings
_SHA256_RE = re.compile(r"^[0-9a-fA-F]{64}$")


def _extract_checksum_from_node(node) -> str | None:
    """
    Try to extract a 64-char hex checksum from a JSON-LD file node.
    Handles these common shapes:
    - checksum or sha256sum fields as plain string
    - checksum fields as dict with '@value'
    - nested values under the allowed keys (lists or '@value' objects)
    """

    def find_in_value(v):
        if isinstance(v, str):
            s = v.strip()
            if _SHA256_RE.match(s):
                return s
        if isinstance(v, dict):
            # common JSON-LD value object
            if "@value" in v and isinstance(v["@value"], str):
                res = find_in_value(v["@value"])
                if res:
                    return res
            # try all nested dict values
            for vv in v.values():
                res = find_in_value(vv)
                if res:
                    return res
        if isinstance(v, list):
            for item in v:
                res = find_in_value(item)
                if res:
                    return res
        return None

    # Only inspect the explicitly allowed keys to avoid false positives.
    for key in ("checksum", "sha256sum", "sha256", "databus:checksum"):
        if key in node:
            res = find_in_value(node[key])
            if res:
                return res

    return None


# Hosts that require Vault token based authentication. Central source of truth.
VAULT_REQUIRED_HOSTS = {
    "data.dbpedia.io",
    "data.dev.dbpedia.link",
}


class DownloadAuthError(Exception):
    """Raised when an authorization problem occurs during download."""


def format_download_connection_error(error: requests.exceptions.ConnectionError | requests.exceptions.Timeout) -> str:
    """Return a concise message for a failed download connection."""
    request = getattr(error, "request", None)
    request_url = getattr(request, "url", "")
    host = urlparse(request_url).hostname or "the remote server"

    if isinstance(error, requests.exceptions.Timeout):
        return f"Could not connect to {host}: the request timed out."

    return (
        f"Could not connect to {host}. "
        "Check the server address and your network connection."
    )


def _extract_checksums_from_jsonld(json_str: str) -> dict:
    """
    Parse a JSON-LD string and return a mapping of file URI (and @id) -> checksum.

    Uses the existing _extract_checksum_from_node logic to extract checksums
    from `Part` nodes. Both the node's `file` and `@id` (if present and a
    string) are mapped to the checksum to preserve existing lookup behavior.
    """
    try:
        jd = json.loads(json_str)
    except Exception:
        return {}
    if isinstance(jd, dict):
        graph = jd.get("@graph", [])
    elif isinstance(jd, list):
        graph = jd
    else:
        return {}

    checksums: dict = {}
    for node in graph:
        if node.get("@type") == "Part":
            expected = _extract_checksum_from_node(node)
            if not expected:
                continue
            file_uri = node.get("file")
            if isinstance(file_uri, str):
                checksums[file_uri] = expected
            node_id = node.get("@id")
            if isinstance(node_id, str):
                checksums[node_id] = expected
    return checksums


def _resolve_checksums_for_urls(file_urls: List[str], databus_key: str | None) -> dict:
    """
    Group file URLs by their Version URI, fetch each Version JSON-LD once,
    and return a combined url->checksum mapping for the provided URLs.

    Best-effort: failures to fetch or parse individual versions are skipped.
    """
    versions_map: dict = {}
    for file_url in file_urls:
        try:
            host, accountId, groupId, artifactId, versionId, fileId = get_databus_id_parts_from_file_url(file_url)
        except Exception:
            continue
        if versionId is None:
            continue
        if host is None or accountId is None or groupId is None or artifactId is None:
            continue
        version_uri = f"https://{host}/{accountId}/{groupId}/{artifactId}/{versionId}"
        versions_map.setdefault(version_uri, []).append(file_url)

    checksums: dict = {}
    for version_uri, urls_in_version in versions_map.items():
        try:
            json_str = fetch_databus_jsonld(version_uri, databus_key=databus_key)
            extracted_checksums = _extract_checksums_from_jsonld(json_str)
            for url in urls_in_version:
                if url in extracted_checksums:
                    checksums[url] = extracted_checksums[url]
        except Exception:
            # Best-effort: skip versions we cannot fetch or parse
            continue
    return checksums


class _TruncatedDownloadError(IOError):
    """Raised when the number of downloaded bytes does not match Content-Length."""


PARTIAL_DIR = ".databus-partial"


def _partial_paths(filename: str) -> tuple[str, str]:
    """Return the staging path for `filename` and its resume metadata path.

    Staging files live in a hidden subdirectory, so they never clash with a real
    file of the dataset (for example one that is itself named `data.ttl.part`).
    Payloads and metadata use separate folders, so the metadata of `data.ttl`
    never shares a path with the staged payload of a file named `data.ttl.json`.
    """
    directory, name = os.path.split(filename)
    staging = os.path.join(directory, PARTIAL_DIR)
    return (
        os.path.join(staging, "files", name),
        os.path.join(staging, "meta", name + ".json"),
    )


def _resume_validator(headers) -> str | None:
    """Return a value usable in If-Range: a strong ETag, else Last-Modified.

    Weak ETags (W/"...") are not allowed in If-Range, so they are skipped.
    """
    etag = (headers.get("ETag") or "").strip()
    if etag and not etag.startswith("W/"):
        return etag
    last_modified = (headers.get("Last-Modified") or "").strip()
    return last_modified or None


def _remove_partial(part_path: str, meta_path: str) -> None:
    for path in (part_path, meta_path):
        with contextlib.suppress(OSError):
            if os.path.exists(path):
                os.remove(path)
    # Drop the staging folders once nothing else is being downloaded into them
    # (rmdir fails, and is ignored, while a folder is not empty).
    for folder in (
        os.path.dirname(part_path),
        os.path.dirname(meta_path),
        os.path.dirname(os.path.dirname(part_path)),
    ):
        with contextlib.suppress(OSError):
            os.rmdir(folder)


def _read_resume_state(
    url: str, part_path: str, meta_path: str
) -> tuple[int, str | None, str | None]:
    """Return (bytes on disk, If-Range validator, final URL) for a resumable partial file.

    A partial file is only resumed if it was written for the same URL and the server
    gave a validator for it; otherwise it is removed and the download starts over.
    The final URL is where the partial bytes came from after redirects.
    """
    if not os.path.exists(part_path):
        _remove_partial(part_path, meta_path)
        return 0, None, None
    try:
        with open(meta_path, encoding="utf-8") as f:
            meta = json.load(f)
        offset = os.path.getsize(part_path)
    except (OSError, ValueError):
        meta, offset = None, 0
    validator = meta.get("validator") if isinstance(meta, dict) else None
    if not validator or meta.get("url") != url or offset <= 0:
        _remove_partial(part_path, meta_path)
        return 0, None, None
    return offset, validator, meta.get("final_url")


def _parse_content_range(value: str) -> tuple[int | None, int | None, int | None]:
    """Parse 'bytes <start>-<end>/<total>' into (start, end, total); total is None when '*'."""
    match = re.fullmatch(r"\s*bytes\s+(\d+)-(\d+)/(\d+|\*)\s*", value or "")
    if not match:
        return None, None, None
    total = None if match.group(3) == "*" else int(match.group(3))
    return int(match.group(1)), int(match.group(2)), total


def _validate_max_retries(max_retries: int) -> int:
    if isinstance(max_retries, bool) or not isinstance(max_retries, int) or max_retries < 0:
        raise ValueError(
            f"max_retries must be a non-negative integer, got {max_retries!r}"
        )
    return max_retries


def _is_transient_download_error(exc: Exception) -> bool:
    if isinstance(exc, requests.exceptions.SSLError):
        return False
    if isinstance(
        exc,
        (
            requests.exceptions.Timeout,
            requests.exceptions.ConnectionError,
            requests.exceptions.ChunkedEncodingError,
            _TruncatedDownloadError,
        ),
    ):
        return True
    if isinstance(exc, requests.exceptions.HTTPError):
        response = getattr(exc, "response", None)
        if response is not None and response.status_code in RETRYABLE_STATUS_CODES:
            return True
    return False


def _parse_retry_after(value: str) -> float | None:
    raw = value.strip()
    if not raw:
        return None
    try:
        seconds = float(raw)
        return seconds if math.isfinite(seconds) and seconds >= 0 else None
    except ValueError:
        pass
    try:
        dt = email.utils.parsedate_to_datetime(raw)
    except (TypeError, ValueError, IndexError):
        return None
    if dt is None:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return max(0.0, (dt - datetime.now(dt.tzinfo)).total_seconds())


def _compute_retry_delay(
    retry_num: int,
    exc: Exception,
    backoff_base: float = DEFAULT_RETRY_BACKOFF_BASE,
    max_delay: float = MAX_RETRY_DELAY,
) -> float:
    delay = min(backoff_base * (2 ** (retry_num - 1)), max_delay)
    if isinstance(exc, requests.exceptions.HTTPError):
        response = getattr(exc, "response", None)
        if response is not None:
            retry_after = response.headers.get("Retry-After")
            if retry_after is not None:
                parsed = _parse_retry_after(retry_after)
                if parsed is not None:
                    return min(parsed, max_delay)
    return delay


def _format_retry_reason(exc: Exception) -> str:
    if isinstance(exc, requests.exceptions.HTTPError):
        response = getattr(exc, "response", None)
        if response is not None:
            return f"HTTP {response.status_code}"
    detail = str(exc).strip()
    if detail:
        return f"{type(exc).__name__}: {detail}"
    return type(exc).__name__


def _download_file(
    url,
    localDir,
    vault_token_file=None,
    databus_key=None,
    auth_url=None,
    client_id=None,
    compression=None,
    convert_format=None,
    graph_name=None,
    base_uri=None,
    graph_mode=None,
    validate_checksum: bool = False,
    expected_checksum: str | None = None,
    manifest_context=None,
    user_agent: str | None = None,
    max_retries: int = DEFAULT_MAX_RETRIES,
) -> None:
    """Download a file with automatic retries and exponential backoff on transient failures."""
    max_retries = _validate_max_retries(max_retries)

    for attempt in range(max_retries + 1):
        try:
            completed = _download_file_once(
                url=url,
                localDir=localDir,
                vault_token_file=vault_token_file,
                databus_key=databus_key,
                auth_url=auth_url,
                client_id=client_id,
                compression=compression,
                convert_format=convert_format,
                graph_name=graph_name,
                base_uri=base_uri,
                graph_mode=graph_mode,
                validate_checksum=validate_checksum,
                expected_checksum=expected_checksum,
                manifest_context=manifest_context,
                user_agent=user_agent,
            )
            if attempt > 0 and completed:
                print(
                    f"Download succeeded for {url} on retry {attempt}/{max_retries}."
                )
            return
        except Exception as exc:
            if not _is_transient_download_error(exc):
                raise
            reason = _format_retry_reason(exc)
            if attempt >= max_retries:
                if max_retries > 0:
                    print(
                        f"Download failed for {url} after {max_retries} retries ({reason})."
                    )
                raise
            retry_num = attempt + 1
            delay = _compute_retry_delay(retry_num, exc)
            print(
                f"WARNING: Transient download error for {url} ({reason}). "
                f"Retrying in {delay:g}s (attempt {retry_num}/{max_retries})..."
            )
            time.sleep(delay)


def _download_file_once(
    url,
    localDir,
    vault_token_file=None,
    databus_key=None,
    auth_url=None,
    client_id=None,
    compression=None,
    convert_format=None,
    graph_name=None,
    base_uri=None,
    graph_mode=None,
    validate_checksum: bool = False,
    expected_checksum: str | None = None,
    manifest_context=None,
    user_agent: str | None = None,
) -> None:
    """Download a file from the internet with a progress bar using tqdm.

    Args:
        url: The URL of the file to download.
        localDir: Local directory to download file to. If None, the databus folder structure is created in the current working directory.
        vault_token_file: Path to Vault refresh token file.
        databus_key: Databus API key for protected downloads.
        auth_url: Keycloak token endpoint URL.
        client_id: Client ID for token exchange.
        compression: Target compression format for on-the-fly conversion.
                     Source compression is auto-detected from the file extension.
        convert_format: Target RDF/tabular format for on-the-fly conversion.
        graph_name: Named graph URI for Triple -> Quad conversion (Layer 3).
        base_uri: Base URI for CSV -> Triple conversion (Layer 3).
        graph_mode: Optional graph sidecar mode. Currently supports 'download-url'.
        validate_checksum: Whether to validate checksums after downloading.
        user_agent: HTTP User-Agent for file HEAD and GET requests. None uses
                    the versioned databus-python-client default.
        expected_checksum: The expected checksum of the file.
    """
    _validate_graph_mode(graph_mode)
    source_url = url
    local_dir_was_given = localDir is not None
    localDir = _get_download_directory(url, localDir)
    if not local_dir_was_given:
        print(f"local directory not given, using {os.path.relpath(localDir)}")

    file = url.split("/")[-1]
    filename = os.path.join(localDir, file)
    print(f"Download file: {url}")
    dirpath = os.path.dirname(filename)
    if dirpath:
        os.makedirs(dirpath, exist_ok=True)  # Create the necessary directories

    # --- 1. Get redirect URL by requesting HEAD ---
    headers = {"User-Agent": DEFAULT_USER_AGENT if user_agent is None else user_agent}

    # --- 1a. public databus ---
    response = requests.head(url, headers=headers, timeout=30, allow_redirects=False)

    # Check for redirect and update URL if necessary
    if response.headers.get("Location") and response.status_code in [
        301,
        302,
        303,
        307,
        308,
    ]:
        url = urljoin(url, response.headers["Location"])
        print("Redirects url: ", url)
        # Re-do HEAD request on redirect URL
        response = requests.head(url, headers=headers, timeout=30)

    # Extract hostname from final URL (after redirect) to check if vault token needed.
    # This is the actual download location that may require authentication.
    parsed = urlparse(url)
    host = parsed.hostname

    # --- 1b. Handle 401 on HEAD request ---
    if response.status_code == 401:
        # Check if this is a vault-required host
        if host in VAULT_REQUIRED_HOSTS:
            # Vault-required host: need vault token
            if not vault_token_file:
                raise DownloadAuthError(
                    f"Vault token required for host '{host}', but no token was provided. Please use --vault-token."
                )
            # Token provided; will handle in GET request below
        else:
            # Not a vault host; might need databus API key
            if not databus_key:
                raise DownloadAuthError(
                    "Databus API key not given for protected download"
                )
            headers["X-API-KEY"] = databus_key
            response = requests.head(url, headers=headers, timeout=30)

    # --- 2. Try direct GET to redirected URL ---
    headers["Accept-Encoding"] = (
        "identity"  # disable gzip to get correct content-length
    )
    # Data is staged in <dir>/.databus-partial/<file> and moved into place when
    # complete. A partial file left by an interrupted attempt is resumed with a
    # Range request; If-Range makes the server send the whole file instead if it
    # changed since the partial was written.
    part_path, meta_path = _partial_paths(filename)
    resume_offset, resume_validator, resume_final_url = _read_resume_state(
        url, part_path, meta_path
    )
    if resume_offset:
        headers["Range"] = f"bytes={resume_offset}-"
        headers["If-Range"] = resume_validator
        print(f"Resuming {file} from byte {resume_offset}")
    response = requests.get(
        url, headers=headers, stream=True, allow_redirects=True, timeout=30
    )
    try:
        www = response.headers.get(
            "WWW-Authenticate", ""
        )  # Check if authentication is required

        # --- 3. Handle authentication responses ---
        # 3a. Server requests Bearer auth. Only attempt token exchange for hosts
        # we explicitly consider Vault-protected (VAULT_REQUIRED_HOSTS). This avoids
        # sending tokens to unrelated hosts and makes auth behavior predictable.
        if response.status_code == 401 and "bearer" in www.lower():
            # If host is not configured for Vault, do not attempt token exchange.
            if host not in VAULT_REQUIRED_HOSTS:
                raise DownloadAuthError(
                    "Server requests Bearer authentication but this host is not configured for Vault token exchange."
                    " Try providing a databus API key with --databus-key or contact your administrator."
                )

            # Host requires Vault; ensure token file provided.
            if not vault_token_file:
                raise DownloadAuthError(
                    f"Vault token required for host '{host}', but no token was provided. Please use --vault-token."
                )

            # --- 3b. Fetch Vault token and retry ---
            # Token exchange is potentially sensitive and should only be performed
            # for known hosts. __get_vault_access__ handles reading the refresh
            # token and exchanging it; errors are translated to DownloadAuthError
            # for user-friendly CLI output.
            vault_token = __get_vault_access__(url, vault_token_file, auth_url, client_id)
            headers["Authorization"] = f"Bearer {vault_token}"

            # Retry with token
            close_fn = getattr(response, "close", None)
            if callable(close_fn):
                close_fn()
            response = requests.get(url, headers=headers, stream=True, timeout=30)

            # Map common auth failures to friendly messages
            if response.status_code == 401:
                raise DownloadAuthError(
                    "Vault token is invalid or expired. Please generate a new token."
                )
            if response.status_code == 403:
                raise DownloadAuthError(
                    "Vault token is valid but has insufficient permissions to access this file."
                )

        # 3c. Generic forbidden without Bearer challenge
        if response.status_code == 403:
            raise DownloadAuthError(
                "Access forbidden: your token or API key does not have permission to download this file."
            )

        # 3d. Generic unauthorized without Bearer
        if response.status_code == 401:
            raise DownloadAuthError(
                "Unauthorized: access denied. Check your --databus-key or --vault-token settings."
            )

        resuming = False
        total_size_in_bytes = 0
        restart_reason = None
        if resume_offset and response.status_code == 416:
            # The server cannot serve the requested range (for example the file shrank).
            restart_reason = "HTTP 416"
        elif resume_offset and response.status_code == 206:
            start, end, total = _parse_content_range(
                response.headers.get("Content-Range", "")
            )
            final_url = getattr(response, "url", None) or url
            if resume_final_url and final_url != resume_final_url:
                # A strong ETag only identifies a file on one server; a mirror may
                # reuse it for different bytes.
                restart_reason = "the download now comes from a different location"
            elif start != resume_offset or total is None or end != total - 1:
                # Only a range that runs from our offset to a known end can be appended.
                restart_reason = "unexpected Content-Range"
            else:
                resuming = True
                total_size_in_bytes = total
        if restart_reason:
            # Drop the partial file and download from the start.
            print(f"Cannot resume {file} ({restart_reason}); restarting the download")
            close_fn = getattr(response, "close", None)
            if callable(close_fn):
                close_fn()
            _remove_partial(part_path, meta_path)
            resume_offset = 0
            headers.pop("Range", None)
            headers.pop("If-Range", None)
            response = requests.get(
                url, headers=headers, stream=True, allow_redirects=True, timeout=30
            )

        try:
            response.raise_for_status()  # Raise if still failing
        except requests.exceptions.HTTPError as e:
            if response.status_code == 404:
                print(f"WARNING: Skipping file {url} because it was not found (404).")
                if manifest_context is not None:
                    manifest_context.record_file(
                        url=url,
                        status="failed",
                        error_message="404 Not Found",
                    )
                return False
            else:
                raise e

        # --- 4. Download with progress bar ---
        if response.status_code == 206 and not resuming:
            # A partial response to a request without Range (or after a restart)
            # would be saved as if it were the whole file.
            raise _TruncatedDownloadError(
                f"Server sent a partial response for {file} without a matching range request"
            )
        if not resuming:
            # A 200 means the server ignored the range or the file changed: start over.
            resume_offset = 0
            total_size_in_bytes = int(response.headers.get("content-length", 0))
            _remove_partial(part_path, meta_path)
            os.makedirs(os.path.dirname(part_path), exist_ok=True)
            os.makedirs(os.path.dirname(meta_path), exist_ok=True)
            validator = _resume_validator(response.headers)
            if validator:
                with open(meta_path, "w", encoding="utf-8") as mf:
                    json.dump(
                        {
                            "url": url,
                            "final_url": getattr(response, "url", None) or url,
                            "validator": validator,
                        },
                        mf,
                    )
        resumable = os.path.exists(meta_path)
        block_size = 1024  # 1 KiB

        progress_bar = tqdm(
            total=total_size_in_bytes, initial=resume_offset, unit="iB", unit_scale=True
        )
        file_opened = False
        try:
            with open(part_path, "ab" if resuming else "wb") as f:
                file_opened = True
                for data in response.iter_content(block_size):
                    progress_bar.update(len(data))
                    f.write(data)
        except BaseException:
            # Keep a resumable partial file for the next attempt; remove anything else.
            if file_opened and not resumable:
                _remove_partial(part_path, meta_path)
            raise
        finally:
            progress_bar.close()

    finally:
        # Guard for lightweight test doubles that omit close()
        close_fn = getattr(response, "close", None)
        if callable(close_fn):
            close_fn()

    # --- 5. Verify download size ---
    if total_size_in_bytes != 0 and progress_bar.n != total_size_in_bytes:
        if not resumable:
            _remove_partial(part_path, meta_path)
        raise _TruncatedDownloadError(
            "Downloaded size does not match Content-Length header"
        )

    # --- 6. Validate checksum on the staged file, before it replaces anything ---
    actual_checksum = None
    if validate_checksum:
        try:
            actual_checksum, _ = compute_sha256_and_length(part_path)
        except (OSError, IOError) as e:
            print(f"WARNING: error computing checksum for {filename}: {e}")
            actual_checksum = None

        if expected_checksum is None:
            print(
                f"WARNING: no expected checksum available for {filename}; skipping validation"
            )
        elif actual_checksum is None:
            print(
                f"WARNING: could not compute checksum for {filename}; skipping validation"
            )
        else:
            if actual_checksum.lower() != expected_checksum.lower():
                # Leave any existing destination file untouched.
                _remove_partial(part_path, meta_path)
                raise IOError(
                    f"Checksum mismatch for {filename}: expected {expected_checksum}, got {actual_checksum}"
                )

    os.replace(part_path, filename)
    _remove_partial(part_path, meta_path)

    # --- 7. Unified compression/format conversion pass ---
    source_compression = _detect_compression_format(file)
    should_convert_compression, source_fmt = _should_convert_compression(
        file, compression
    )
    needs_format_conversion = convert_format is not None

    if not should_convert_compression and not needs_format_conversion:
        _write_graph_sidecars([filename], source_url, graph_mode)
        if manifest_context is not None:
            manifest_context.record_file(
                url=url,
                status="success",
                sha256=actual_checksum or expected_checksum,
                size_bytes=total_size_in_bytes if total_size_in_bytes else None,
                downloaded_at=datetime.now(timezone.utc).isoformat(),
            )
        return True

    temp_paths: list[str] = []
    try:
        # Compression-only path: convert directly from the downloaded file.
        # _convert_compression_format deletes the source after success,
        # so the original downloaded file is removed automatically.
        if should_convert_compression and not needs_format_conversion:
            if source_fmt is None:
                # Source file is uncompressed — compress it directly to
                # the target compression format.
                target_filepath = filename + COMPRESSION_EXTENSIONS[compression]
                print(f"Compressing {file} -> {os.path.basename(target_filepath)}...")
                with open(filename, "rb") as sf:
                    with COMPRESSION_MODULES[compression].open(
                        target_filepath, "wb"
                    ) as tf:
                        shutil.copyfileobj(sf, tf)
                os.remove(filename)
                print(f"Compression complete: {os.path.basename(target_filepath)}")
            elif compression.lower() == "none":
                # Decompress — strip compression extension, save plain file.
                target_filename = _get_converted_filename(file, source_fmt, "none")
                target_filepath = os.path.join(localDir, target_filename)
                _convert_compression_format(filename, target_filepath, source_fmt, "none")
            else:
                target_filename = _get_converted_filename(file, source_fmt, compression)
                target_filepath = os.path.join(localDir, target_filename)
                _convert_compression_format(
                    filename,
                    target_filepath,
                    source_fmt,
                    compression,
                )
            _write_graph_sidecars([target_filepath], source_url, graph_mode)
            if manifest_context is not None:
                manifest_context.record_file(
                    url=url,
                    status="success",
                    sha256=actual_checksum or expected_checksum,
                    size_bytes=total_size_in_bytes if total_size_in_bytes else None,
                    downloaded_at=datetime.now(timezone.utc).isoformat(),
                )
            return True

        # Early exit: if format conversion is requested but input format
        # already matches target format, skip decompression and conversion
        # entirely — no work needed for the format part.
        if needs_format_conversion and source_compression is not None:
            detected_input_format = detect_format_from_filename(file)
            normalized_target = normalize_format(convert_format)
            if detected_input_format == normalized_target:
                # Format is already correct. Only handle compression if needed.
                if should_convert_compression and compression:
                    target_filename = _get_converted_filename(
                        file, source_fmt, compression
                    )
                    target_filepath = os.path.join(localDir, target_filename)
                    _convert_compression_format(filename, target_filepath, source_fmt, compression)
                    final_paths = [target_filepath]
                else:
                    final_paths = [filename]
                # No format conversion needed, no further work.
                _write_graph_sidecars(final_paths, source_url, graph_mode)
                if manifest_context is not None:
                    manifest_context.record_file(
                        url=url,
                        status="success",
                        sha256=actual_checksum or expected_checksum,
                        size_bytes=total_size_in_bytes if total_size_in_bytes else None,
                        downloaded_at=datetime.now(timezone.utc).isoformat(),
                    )
                return True

        # Determine input for format conversion.
        # If source is compressed, decompress once to a safe temporary file.
        conversion_input_path = filename
        if source_compression is not None:
            source_ext = COMPRESSION_EXTENSIONS[source_compression]
            stripped_name = file
            if stripped_name.lower().endswith(source_ext):
                stripped_name = stripped_name[: -len(source_ext)]
            _, format_ext = os.path.splitext(stripped_name)

            with tempfile.NamedTemporaryFile(
                delete=False,
                suffix=format_ext,
                dir=localDir,
            ) as temp_decompressed:
                temp_decompressed_path = temp_decompressed.name
            temp_paths.append(temp_decompressed_path)

            print(f"Decompressing {file}...")
            with COMPRESSION_MODULES[source_compression].open(filename, "rb") as sf:
                with open(temp_decompressed_path, "wb") as tf:
                    shutil.copyfileobj(sf, tf)

            conversion_input_path = temp_decompressed_path

        # Determine whether this is a Quad -> Triple (Layer 3) conversion.
        # This direction produces multiple output files (one per named
        # graph) written into a subdirectory, rather than a single file —
        # so it is handled separately from the standard single-file path
        # below (no recompression, no single-file delete-and-replace).
        normalized_convert_format = normalize_format(convert_format)
        target_class = get_format_class(normalized_convert_format)
        source_format_for_mapping = detect_format_from_filename(conversion_input_path)
        source_class_for_mapping = (
            get_format_class(source_format_for_mapping)
            if source_format_for_mapping else None
        )
        is_quad_to_triple = (source_class_for_mapping == "quads" and target_class == "triples")

        if is_quad_to_triple:
            # Output directory name = original filename with compression and
            # format extensions stripped (e.g. "data.nq.gz" -> "data").
            output_stem = get_converted_filename(file, convert_format)
            target_ext = FORMAT_TO_EXTENSION.get(normalized_convert_format, "")
            if target_ext and output_stem.lower().endswith(target_ext):
                output_stem = output_stem[: -len(target_ext)]
            output_dir = os.path.join(localDir, output_stem)

            convert_file(
                conversion_input_path,
                output_dir,
                convert_format,
                graph_name=graph_name,
                base_uri=base_uri,
            )
            final_paths = _collect_files(output_dir)
            _write_graph_sidecars(final_paths, source_url, graph_mode)

            # Delete the original downloaded (possibly compressed) file —
            # the split output directory replaces it.
            if os.path.exists(filename):
                os.remove(filename)
                print(f"Removed original file: {os.path.basename(filename)}")
            if manifest_context is not None:
                manifest_context.record_file(
                    url=url,
                    status="success",
                    sha256=actual_checksum or expected_checksum,
                    size_bytes=total_size_in_bytes if total_size_in_bytes else None,
                    downloaded_at=datetime.now(timezone.utc).isoformat(),
                )
            return True

        # Standard single-output-file path (Layer 2, and the remaining
        # Layer 3 directions: Triple<->Quad, Triple<->TSD, Quad->TSD).
        converted_basename = get_converted_filename(file, convert_format)
        converted_uncompressed_path = os.path.join(localDir, converted_basename)
        convert_file(
            conversion_input_path,
            converted_uncompressed_path,
            convert_format,
            graph_name=graph_name,
            base_uri=base_uri,
        )

        # Delete the original downloaded file after successful format conversion,
        # unless the converted output is the same file (same format, same path).
        if os.path.abspath(filename) != os.path.abspath(converted_uncompressed_path):
            if os.path.exists(filename):
                os.remove(filename)
                print(f"Removed original file: {os.path.basename(filename)}")

        # Recompress converted output when needed.
        # Three cases:
        # 1. Source was compressed + --compression given -> use target compression
        # 2. Source was compressed, no --compression given -> recompress with original
        # 3. Source was NOT compressed + --compression given -> compress the output
        # 4. Source was NOT compressed, no --compression given -> no compression
        if source_compression is not None:
            if should_convert_compression and compression:
                # 'none' means no recompression after format conversion
                final_compression = None if compression.lower() == "none" else compression
            else:
                final_compression = source_compression
        elif compression and compression.lower() != "none":
            # Source was uncompressed but user explicitly requested --compression
            final_compression = compression
        else:
            final_compression = None

        if final_compression is not None:
            recompressed_path = (
                converted_uncompressed_path + COMPRESSION_EXTENSIONS[final_compression]
            )
            print(
                f"Recompressing {os.path.basename(converted_uncompressed_path)} -> {os.path.basename(recompressed_path)}..."
            )
            with open(converted_uncompressed_path, "rb") as sf:
                with COMPRESSION_MODULES[final_compression].open(
                    recompressed_path, "wb"
                ) as tf:
                    shutil.copyfileobj(sf, tf)

            os.remove(converted_uncompressed_path)
            final_paths = [recompressed_path]
        else:
            final_paths = [converted_uncompressed_path]
        _write_graph_sidecars(final_paths, source_url, graph_mode)
    finally:
        for temp_path in temp_paths:
            if os.path.exists(temp_path):
                os.remove(temp_path)

    # Record file to manifest only after all conversion completes successfully.
    # This ensures the manifest reflects the actual final output, not just the download.
    if manifest_context is not None:
        manifest_context.record_file(
            url=url,
            status="success",
            sha256=actual_checksum or expected_checksum,
            size_bytes=total_size_in_bytes if total_size_in_bytes else None,
            downloaded_at=datetime.now(timezone.utc).isoformat(),
        )

    return True

def _download_files(
    urls: List[str],
    localDir: str,
    vault_token_file: str = None,
    databus_key: str = None,
    auth_url: str = None,
    client_id: str = None,
    compression: str = None,
    convert_format: str = None,
    graph_name: str = None,
    base_uri: str = None,
    graph_mode: str = None,
    manifest_context=None,
    validate_checksum: bool = False,
    checksums: dict | None = None,
    user_agent: str | None = None,
    max_retries: int = DEFAULT_MAX_RETRIES,
) -> None:
    """Download multiple files from the databus.

    Args:
        urls: List of file download URLs.
        localDir: Local directory to download files to. If None, the databus folder structure is created in the current working directory.
        vault_token_file: Path to Vault refresh token file.
        databus_key: Databus API key for protected downloads.
        auth_url: Keycloak token endpoint URL.
        client_id: Client ID for token exchange.
        compression: Target compression format for on-the-fly conversion.
        convert_format: Target RDF/tabular format for on-the-fly conversion.
        graph_name: Named graph URI for Triple -> Quad conversion (Layer 3).
        base_uri: Base URI for CSV -> Triple conversion (Layer 3).
        graph_mode: Optional graph sidecar mode. Currently supports 'download-url'.
        validate_checksum: Whether to validate checksums after downloading.
        user_agent: HTTP User-Agent for file HEAD and GET requests. None uses
                    the versioned databus-python-client default.
        checksums: Dictionary mapping URLs to their expected checksums.
    """
    for url in urls:
        expected = None
        if checksums and isinstance(checksums, dict):
            expected = checksums.get(url)
        _download_file(
            url=url,
            localDir=localDir,
            vault_token_file=vault_token_file,
            databus_key=databus_key,
            auth_url=auth_url,
            client_id=client_id,
            compression=compression,
            convert_format=convert_format,
            graph_name=graph_name,
            base_uri=base_uri,
            graph_mode=graph_mode,
            validate_checksum=validate_checksum,
            expected_checksum=expected,
            manifest_context=manifest_context,
            user_agent=user_agent,
            max_retries=max_retries,
        )


def _get_sparql_query_of_collection(uri: str, databus_key: str | None = None) -> str:
    """Get SPARQL query of collection members from databus collection URI.

    Args:
        uri: The full databus collection URI.
        databus_key: Optional Databus API key for authentication on protected resources.

    Returns:
        SPARQL query string to get download URLs of all files in the collection.
    """
    headers = {"Accept": "text/sparql"}
    if databus_key is not None:
        headers["X-API-KEY"] = databus_key

    response = requests.get(uri, headers=headers, timeout=30)
    response.raise_for_status()
    return response.text


def _query_sparql_endpoint(endpoint_url, query, databus_key=None) -> dict:
    """Query a SPARQL endpoint and return results in JSON format.

    Args:
        endpoint_url: The URL of the SPARQL endpoint.
        query: The SPARQL query string.
        databus_key: Optional API key for authentication.

    Returns:
        Dictionary containing the query results.
    """
    sparql = SPARQLWrapper(endpoint_url)
    sparql.setMethod("POST")
    sparql.setQuery(query)
    sparql.setReturnFormat(JSON)
    if databus_key is not None:
        sparql.setCustomHttpHeaders({"X-API-KEY": databus_key})
    results = sparql.query().convert()
    return results


def _get_file_download_urls_from_sparql_query(
    endpoint_url, query, databus_key=None
) -> List[str]:
    """Execute a SPARQL query to get databus file download URLs.

    Args:
        endpoint_url: The URL of the SPARQL endpoint.
        query: The SPARQL query string.
        databus_key: Optional API key for authentication.

    Returns:
        List of file download URLs.
    """
    result_dict = _query_sparql_endpoint(endpoint_url, query, databus_key=databus_key)

    bindings = result_dict.get("results", {}).get("bindings")
    if not isinstance(bindings, list):
        raise ValueError("Invalid SPARQL response: 'bindings' missing or not a list")

    urls: List[str] = []

    for binding in bindings:
        if not isinstance(binding, dict) or len(binding) != 1:
            raise ValueError(f"Invalid SPARQL binding structure: {binding}")

        value_dict = next(iter(binding.values()))
        value = value_dict.get("value")

        if not isinstance(value, str):
            raise ValueError(f"Invalid SPARQL value field: {value_dict}")

        urls.append(value)

    return urls


def __get_vault_access__(
    download_url: str, token_file: str, auth_url: str, client_id: str
) -> str:
    """
    Get Vault access token for a protected databus download.
    """
    # 1. Load refresh token
    refresh_token = os.environ.get("REFRESH_TOKEN")
    if not refresh_token:
        if not os.path.exists(token_file):
            raise FileNotFoundError(f"Vault token file not found: {token_file}")
        with open(token_file, "r") as f:
            refresh_token = f.read().strip()
    if len(refresh_token) < 80:
        print(f"Warning: token from {token_file} is short (<80 chars)")

    # 2. Refresh token -> access token
    resp = requests.post(
        auth_url,
        data={
            "client_id": client_id,
            "grant_type": "refresh_token",
            "refresh_token": refresh_token,
        },
        timeout=30,
    )
    resp.raise_for_status()
    access_token = resp.json()["access_token"]

    # 3. Extract host as audience
    # Remove protocol prefix
    if download_url.startswith("https://"):
        host_part = download_url[len("https://") :]
    elif download_url.startswith("http://"):
        host_part = download_url[len("http://") :]
    else:
        host_part = download_url
    audience = host_part.split("/")[0]  # host is before first "/"

    # 4. Access token -> Vault token
    resp = requests.post(
        auth_url,
        data={
            "client_id": client_id,
            "grant_type": "urn:ietf:params:oauth:grant-type:token-exchange",
            "subject_token": access_token,
            "audience": audience,
        },
        timeout=30,
    )
    resp.raise_for_status()
    vault_token = resp.json()["access_token"]

    print(f"Using Vault access token for {download_url}")
    return vault_token


def _download_collection(
    uri: str,
    endpoint: str,
    localDir: str,
    vault_token: str = None,
    databus_key: str = None,
    auth_url: str = None,
    client_id: str = None,
    compression: str = None,
    convert_format: str = None,
    graph_name: str = None,
    base_uri: str = None,
    graph_mode: str = None,
    manifest_context=None,
    validate_checksum: bool = False,
    user_agent: str | None = None,
    max_retries: int = DEFAULT_MAX_RETRIES,
) -> None:
    """Download all files in a databus collection.

    Args:
        uri: The full databus collection URI.
        endpoint: The databus SPARQL endpoint URL.
        localDir: Local directory to download files to. If None, the databus folder structure is created in the current working directory.
        vault_token: Path to Vault refresh token file for protected downloads.
        databus_key: Databus API key for protected downloads.
        auth_url: Keycloak token endpoint URL.
        client_id: Client ID for token exchange.
        compression: Target compression format for on-the-fly conversion.
        convert_format: Target RDF/tabular format for on-the-fly conversion.
        graph_name: Named graph URI for Triple -> Quad conversion (Layer 3).
        base_uri: Base URI for CSV -> Triple conversion (Layer 3).
        graph_mode: Optional graph sidecar mode. Currently supports 'download-url'.
        validate_checksum: Whether to validate checksums after downloading.
        user_agent: HTTP User-Agent for file HEAD and GET requests. None uses
                    the versioned databus-python-client default.
    """
    query = _get_sparql_query_of_collection(uri, databus_key=databus_key)
    file_urls = _get_file_download_urls_from_sparql_query(
        endpoint, query, databus_key=databus_key
    )

    # If checksum validation requested, attempt to build url->checksum mapping
    checksums: dict = {}
    if validate_checksum:
        checksums = _resolve_checksums_for_urls(list(file_urls), databus_key)

    _download_files(
        list(file_urls),
        localDir,
        vault_token_file=vault_token,
        databus_key=databus_key,
        auth_url=auth_url,
        client_id=client_id,
        compression=compression,
        convert_format=convert_format,
        graph_name=graph_name,
        base_uri=base_uri,
        graph_mode=graph_mode,
        manifest_context=manifest_context,
        validate_checksum=validate_checksum,
        checksums=checksums if checksums else None,
        user_agent=user_agent,
        max_retries=max_retries,
    )


def _download_version(
    uri: str,
    localDir: str,
    vault_token_file: str = None,
    databus_key: str = None,
    auth_url: str = None,
    client_id: str = None,
    compression: str = None,
    convert_format: str = None,
    graph_name: str = None,
    base_uri: str = None,
    graph_mode: str = None,
    manifest_context=None,
    validate_checksum: bool = False,
    user_agent: str | None = None,
    max_retries: int = DEFAULT_MAX_RETRIES,
) -> None:
    """Download all files in a databus artifact version.

    Args:
        uri: The full databus artifact version URI.
        localDir: Local directory to download files to. If None, the databus folder structure is created in the current working directory.
        vault_token_file: Path to Vault refresh token file for protected downloads.
        databus_key: Databus API key for protected downloads.
        auth_url: Keycloak token endpoint URL.
        client_id: Client ID for token exchange.
        compression: Target compression format for on-the-fly conversion.
        convert_format: Target RDF/tabular format for on-the-fly conversion.
        graph_name: Named graph URI for Triple -> Quad conversion (Layer 3).
        base_uri: Base URI for CSV -> Triple conversion (Layer 3).
        graph_mode: Optional graph sidecar mode. Currently supports 'download-url'.
        validate_checksum: Whether to validate checksums after downloading.
        user_agent: HTTP User-Agent for file HEAD and GET requests. None uses
                    the versioned databus-python-client default.
    """
    json_str = fetch_databus_jsonld(uri, databus_key=databus_key)
    file_urls = _get_file_download_urls_from_artifact_jsonld(json_str)
    # build url -> checksum mapping from JSON-LD when available
    checksums: dict = {}
    try:
        checksums = _extract_checksums_from_jsonld(json_str)
    except Exception:
        checksums = {}

    _download_files(
        file_urls,
        localDir,
        vault_token_file=vault_token_file,
        databus_key=databus_key,
        auth_url=auth_url,
        client_id=client_id,
        compression=compression,
        convert_format=convert_format,
        graph_name=graph_name,
        base_uri=base_uri,
        graph_mode=graph_mode,
        manifest_context=manifest_context,
        validate_checksum=validate_checksum,
        checksums=checksums,
        user_agent=user_agent,
        max_retries=max_retries,
    )


def _download_artifact(
    uri: str,
    localDir: str,
    all_versions: bool = False,
    vault_token_file: str = None,
    databus_key: str = None,
    auth_url: str = None,
    client_id: str = None,
    compression: str = None,
    convert_format: str = None,
    graph_name: str = None,
    base_uri: str = None,
    graph_mode: str = None,
    manifest_context=None,
    validate_checksum: bool = False,
    user_agent: str | None = None,
    max_retries: int = DEFAULT_MAX_RETRIES,
) -> None:
    """Download files in a databus artifact.

    Args:
        uri: The full databus artifact URI.
        localDir: Local directory to download files to. If None, the databus folder structure is created in the current working directory.
        all_versions: If True, download all versions of the artifact; otherwise, only download the latest version.
        vault_token_file: Path to Vault refresh token file for protected downloads.
        databus_key: Databus API key for protected downloads.
        auth_url: Keycloak token endpoint URL.
        client_id: Client ID for token exchange.
        compression: Target compression format for on-the-fly conversion.
        convert_format: Target RDF/tabular format for on-the-fly conversion.
        graph_name: Named graph URI for Triple -> Quad conversion (Layer 3).
        base_uri: Base URI for CSV -> Triple conversion (Layer 3).
        graph_mode: Optional graph sidecar mode. Currently supports 'download-url'.
        validate_checksum: Whether to validate checksums after downloading.
        user_agent: HTTP User-Agent for file HEAD and GET requests. None uses
                    the versioned databus-python-client default.
    """
    json_str = fetch_databus_jsonld(uri, databus_key=databus_key)
    versions = _get_databus_versions_of_artifact(json_str, all_versions=all_versions)
    if isinstance(versions, str):
        versions = [versions]
    for version_uri in versions:
        print(f"Downloading version: {version_uri}")
        json_str = fetch_databus_jsonld(version_uri, databus_key=databus_key)
        file_urls = _get_file_download_urls_from_artifact_jsonld(json_str)
        # extract checksums for this version
        checksums: dict = {}
        try:
            checksums = _extract_checksums_from_jsonld(json_str)
        except Exception:
            checksums = {}

        _download_files(
            file_urls,
            localDir,
            vault_token_file=vault_token_file,
            databus_key=databus_key,
            auth_url=auth_url,
            client_id=client_id,
            compression=compression,
            convert_format=convert_format,
            graph_name=graph_name,
            base_uri=base_uri,
            graph_mode=graph_mode,
            manifest_context=manifest_context,
            validate_checksum=validate_checksum,
            checksums=checksums,
            user_agent=user_agent,
            max_retries=max_retries,
        )


def _get_databus_versions_of_artifact(
    json_str: str, all_versions: bool
) -> str | List[str]:
    """Parse the JSON-LD of a databus artifact to extract URLs of its versions.

    Args:
        json_str: JSON-LD string of the databus artifact.
        all_versions: If True, return all version URLs; otherwise, return only the latest version URL.

    Returns:
        If all_versions is True: List of all version URLs.
        If all_versions is False: URL of the latest version.
    """
    json_dict = json.loads(json_str)
    versions = json_dict.get("databus:hasVersion")

    if versions is None:
        raise ValueError("No 'databus:hasVersion' field in artifact JSON-LD")

    if isinstance(versions, dict):
        versions = [versions]
    elif not isinstance(versions, list):
        raise ValueError(
            f"Unexpected type for 'databus:hasVersion': {type(versions).__name__}"
        )

    version_urls = [v["@id"] for v in versions if isinstance(v, dict) and "@id" in v]

    if not version_urls:
        raise ValueError("No versions found in artifact JSON-LD")

    version_urls.sort(reverse=True)  # Sort versions in descending order

    if all_versions:
        return version_urls
    return version_urls[0]


def _get_file_download_urls_from_artifact_jsonld(json_str: str) -> List[str]:
    """Parse the JSON-LD of a databus artifact version to extract download URLs.

    Args:
        json_str: JSON-LD string of the databus artifact version.

    Returns:
        List of all file download URLs in the artifact version.
    """

    databusIdUrl: List[str] = []

    json_dict = json.loads(json_str)
    graph = json_dict.get("@graph", [])
    for node in graph:
        if node.get("@type") == "Part":
            file_uri = node.get("file")
            if not isinstance(file_uri, str):
                continue
            databusIdUrl.append(file_uri)
    return databusIdUrl


def _download_group(
    uri: str,
    localDir: str,
    all_versions: bool = False,
    vault_token_file: str = None,
    databus_key: str = None,
    auth_url: str = None,
    client_id: str = None,
    compression: str = None,
    convert_format: str = None,
    graph_name: str = None,
    base_uri: str = None,
    graph_mode: str = None,
    manifest_context=None,
    validate_checksum: bool = False,
    user_agent: str | None = None,
    max_retries: int = DEFAULT_MAX_RETRIES,
) -> None:
    """Download files in a databus group.

    Args:
        uri: The full databus group URI.
        localDir: Local directory to download files to. If None, the databus folder structure is created in the current working directory.
        all_versions: If True, download all versions of each artifact in the group; otherwise, only download the latest version.
        vault_token_file: Path to Vault refresh token file for protected downloads.
        databus_key: Databus API key for protected downloads.
        auth_url: Keycloak token endpoint URL.
        client_id: Client ID for token exchange.
        compression: Target compression format for on-the-fly conversion.
        convert_format: Target RDF/tabular format for on-the-fly conversion.
        graph_name: Named graph URI for Triple -> Quad conversion (Layer 3).
        base_uri: Base URI for CSV -> Triple conversion (Layer 3).
        graph_mode: Optional graph sidecar mode. Currently supports 'download-url'.
        validate_checksum: Whether to validate checksums after downloading.
        user_agent: HTTP User-Agent for file HEAD and GET requests. None uses
                    the versioned databus-python-client default.
    """
    json_str = fetch_databus_jsonld(uri, databus_key=databus_key)
    artifacts = _get_databus_artifacts_of_group(json_str)
    for artifact_uri in artifacts:
        print(f"Download artifact: {artifact_uri}")
        _download_artifact(
            artifact_uri,
            localDir,
            all_versions=all_versions,
            vault_token_file=vault_token_file,
            databus_key=databus_key,
            auth_url=auth_url,
            client_id=client_id,
            compression=compression,
            convert_format=convert_format,
            graph_name=graph_name,
            base_uri=base_uri,
            graph_mode=graph_mode,
            manifest_context=manifest_context,
            validate_checksum=validate_checksum,
            user_agent=user_agent,
            max_retries=max_retries,
        )


def _get_databus_artifacts_of_group(json_str: str) -> List[str]:
    """
    Parse the JSON-LD of a databus group to extract URLs of all artifacts.

    Returns a list of artifact URLs.
    """
    json_dict = json.loads(json_str)
    artifacts = json_dict.get("databus:hasArtifact")

    if artifacts is None:
        return []

    if isinstance(artifacts, dict):
        artifacts_iter = [artifacts]
    elif isinstance(artifacts, list):
        artifacts_iter = artifacts
    else:
        raise ValueError(
            f"Unexpected type for 'databus:hasArtifact': {type(artifacts).__name__}"
        )

    result: List[str] = []
    for item in artifacts_iter:
        if not isinstance(item, dict):
            continue
        uri = item.get("@id")
        if not uri:
            continue
        _, _, _, _, version, _ = get_databus_id_parts_from_file_url(uri)
        if version is None:
            result.append(uri)
    return result


def download(
    localDir: str,
    endpoint: str,
    databusURIs: List[str],
    token=None,
    databus_key=None,
    all_versions=None,
    auth_url="https://auth.dbpedia.org/realms/dbpedia/protocol/openid-connect/token",
    client_id="vault-token-exchange",
    compression=None,
    convert_format=None,
    graph_name=None,
    base_uri=None,
    graph_mode=None,
    validate_checksum: bool = False,
    manifest_context=None,
    user_agent: str | None = None,
    max_retries: int = DEFAULT_MAX_RETRIES,
) -> None:
    """Download datasets from databus.

    Download of files, versions, artifacts, groups or databus collections via their databus URIs or user-defined SPARQL queries that return file download URLs.

    Args:
        localDir: Local directory to download datasets to. If None, the databus folder structure is created in the current working directory.
        endpoint: The databus endpoint URL. If None, inferred from databusURI. Required for user-defined SPARQL queries.
        databusURIs: Databus identifiers to specify datasets to download.
        token: Path to Vault refresh token file for protected downloads.
        databus_key: Databus API key for protected downloads.
        auth_url: Keycloak token endpoint URL. Default is "https://auth.dbpedia.org/realms/dbpedia/protocol/openid-connect/token".
        client_id: Client ID for token exchange. Default is "vault-token-exchange".
        compression: Target compression format for on-the-fly conversion (supported: bz2, gz, xz).
                    Source compression is auto-detected from the file extension.
        convert_format: Target RDF/tabular format for on-the-fly conversion.
        graph_name: Named graph URI for Triple -> Quad conversion (Layer 3).
        base_uri: Base URI for CSV -> Triple conversion (Layer 3).
        graph_mode: Optional graph sidecar mode. Currently supports 'download-url'.
        validate_checksum: Whether to validate checksums after downloading.
        user_agent: HTTP User-Agent for file HEAD and GET requests. None uses
                    the versioned databus-python-client default.
        max_retries: Maximum retry attempts for transient download failures (0 to disable).
    """
    _validate_graph_mode(graph_mode)
    max_retries = _validate_max_retries(max_retries)
    for databusURI in databusURIs:
        host, account, group, artifact, version, file = get_databus_id_parts_from_file_url(databusURI)

        # Determine endpoint per-URI if not explicitly provided
        uri_endpoint = endpoint

        # dataID or databus collection
        if databusURI.startswith("http://") or databusURI.startswith("https://"):
            # Auto-detect sparql endpoint from host if not given
            if uri_endpoint is None:
                uri_endpoint = f"https://{host}/sparql"
            print(f"SPARQL endpoint {uri_endpoint}")

            if group == "collections" and artifact is not None:
                print(f"Downloading collection: {databusURI}")
                _download_collection(
                    databusURI,
                    uri_endpoint,
                    localDir,
                    token,
                    databus_key,
                    auth_url,
                    client_id,
                    compression,
                    convert_format,
                    graph_name=graph_name,
                    base_uri=base_uri,
                    graph_mode=graph_mode,
                    manifest_context=manifest_context,
                    validate_checksum=validate_checksum,
                    user_agent=user_agent,
                    max_retries=max_retries,
                )
            elif file is not None:
                print(f"Downloading file: {databusURI}")
                # Try to fetch expected checksum from the parent Version metadata
                expected = (
                    get_expected_checksum(databusURI, databus_key)
                    if validate_checksum
                    else None
                )

                # Call the worker to download the single file (passes expected checksum)
                _download_file(
                    databusURI,
                    localDir,
                    vault_token_file=token,
                    databus_key=databus_key,
                    auth_url=auth_url,
                    client_id=client_id,
                    compression=compression,
                    convert_format=convert_format,
                    graph_name=graph_name,
                    base_uri=base_uri,
                    graph_mode=graph_mode,
                    manifest_context=manifest_context,
                    validate_checksum=validate_checksum,
                    expected_checksum=expected,
                    user_agent=user_agent,
                    max_retries=max_retries,
                )
            elif version is not None:
                print(f"Downloading version: {databusURI}")
                _download_version(
                    databusURI,
                    localDir,
                    vault_token_file=token,
                    databus_key=databus_key,
                    auth_url=auth_url,
                    client_id=client_id,
                    compression=compression,
                    convert_format=convert_format,
                    graph_name=graph_name,
                    base_uri=base_uri,
                    graph_mode=graph_mode,
                    manifest_context=manifest_context,
                    validate_checksum=validate_checksum,
                    user_agent=user_agent,
                    max_retries=max_retries,
                )
            elif artifact is not None:
                print(
                    f"Downloading {'all' if all_versions else 'latest'} version(s) of artifact: {databusURI}"
                )
                _download_artifact(
                    databusURI,
                    localDir,
                    all_versions=all_versions,
                    vault_token_file=token,
                    databus_key=databus_key,
                    auth_url=auth_url,
                    client_id=client_id,
                    compression=compression,
                    convert_format=convert_format,
                    graph_name=graph_name,
                    base_uri=base_uri,
                    graph_mode=graph_mode,
                    manifest_context=manifest_context,
                    validate_checksum=validate_checksum,
                    user_agent=user_agent,
                    max_retries=max_retries,
                )
            elif group is not None and group != "collections":
                print(
                    f"Downloading group and all its artifacts and versions: {databusURI}"
                )
                _download_group(
                    databusURI,
                    localDir,
                    all_versions=all_versions,
                    vault_token_file=token,
                    databus_key=databus_key,
                    auth_url=auth_url,
                    client_id=client_id,
                    compression=compression,
                    convert_format=convert_format,
                    graph_name=graph_name,
                    base_uri=base_uri,
                    graph_mode=graph_mode,
                    manifest_context=manifest_context,
                    validate_checksum=validate_checksum,
                    user_agent=user_agent,
                    max_retries=max_retries,
                )
            elif account is not None:
                print("accountId not supported yet")  # TODO
            else:
                print(
                    "dataId not supported yet"
                )  # TODO add support for other DatabusIds
        # query in local file
        elif databusURI.startswith("file://"):
            print("query in file not supported yet")
        # query as argument
        else:
            print("QUERY {}", databusURI.replace("\n", " "))
            if uri_endpoint is None:  # endpoint is required for queries (--databus)
                raise ValueError("No endpoint given for query")
            res = _get_file_download_urls_from_sparql_query(
                uri_endpoint, databusURI, databus_key=databus_key
            )

            # If checksum validation requested, try to build url->checksum mapping
            checksums: dict = {}
            if validate_checksum:
                checksums = _resolve_checksums_for_urls(res, databus_key)
                if not checksums:
                    print(
                        "WARNING: Checksum validation enabled but no checksums found for query results."
                    )

            _download_files(
                res,
                localDir,
                vault_token_file=token,
                databus_key=databus_key,
                auth_url=auth_url,
                client_id=client_id,
                compression=compression,
                convert_format=convert_format,
                graph_name=graph_name,
                base_uri=base_uri,
                graph_mode=graph_mode,
                manifest_context=manifest_context,
                validate_checksum=validate_checksum,
                checksums=checksums if checksums else None,
                user_agent=user_agent,
                max_retries=max_retries,
            )
