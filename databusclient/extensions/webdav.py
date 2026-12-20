"""WebDAV/Nextcloud upload helper used by the deploy CLI.

This module computes SHA-256 checksums and sizes for local files and uses
``rclone`` to copy files to a remote WebDAV/Nextcloud instance. The
`upload_to_webdav` function returns a list of metadata dictionaries suitable
for passing to ``deploy_from_metadata``.
"""

import hashlib
import os
import posixpath
import shutil
import subprocess
from urllib.parse import quote, urljoin


def compute_sha256_and_length(filepath):
    """Compute the SHA-256 hex digest and total byte length of a file.

    Args:
        filepath: Path to the file to hash.

    Returns:
        Tuple of (sha256_hex, size_in_bytes).
    """
    sha256 = hashlib.sha256()
    total_length = 0
    with open(filepath, "rb") as f:
        while True:
            chunk = f.read(4096)
            if not chunk:
                break
            sha256.update(chunk)
            total_length += len(chunk)
    return sha256.hexdigest(), total_length


def get_all_files(path):
    """Return a list of all files for a path.

    If `path` is a file, returns a single-element list. If it is a directory,
    walks the directory recursively and returns absolute file paths.
    """
    if os.path.isfile(path):
        return [path]
    files = []
    for root, _, filenames in os.walk(path):
        for name in filenames:
            files.append(os.path.join(root, name))
    return files


def upload_to_webdav(
    source_paths: list[str], remote_name: str, remote_path: str, webdav_url: str
):
    """Upload local files or folders to a configured rclone remote.

    Args:
        source_paths: List of files or directories to upload.
        remote_name: Name of the rclone remote (e.g., "nextcloud").
        remote_path: Destination path on the remote.
        webdav_url: Public WebDAV URL used to construct download URLs.

    Returns:
        A list of dicts with keys: ``filename``, ``checksum``, ``size``, ``url``.

    Raises:
        ValueError: If ``source_paths`` is empty, a directory contains no files,
            or two sources share the same basename.
        FileNotFoundError: If any source path does not exist.
        RuntimeError: If rclone is not installed or exits with a non-zero status.
            Files from earlier ``source_paths`` may already have been uploaded.
    """
    if not source_paths:
        raise ValueError("source_paths must not be empty.")

    missing = [path for path in source_paths if not os.path.exists(path)]
    if missing:
        raise FileNotFoundError(f"Source path(s) not found: {', '.join(missing)}")

    prepared = []
    seen_basenames = set()
    for path in source_paths:
        abs_path = os.path.abspath(path)
        basename = os.path.basename(abs_path)
        if basename in seen_basenames:
            raise ValueError(f"Duplicate source basename: '{basename}'")
        seen_basenames.add(basename)

        if not get_all_files(abs_path):
            raise ValueError(f"Directory contains no files to upload: '{path}'")
        prepared.append((path, abs_path, basename))

    if shutil.which("rclone") is None:
        raise RuntimeError("rclone not found on PATH. Install rclone and retry.")

    result = []
    for path, abs_path, basename in prepared:
        files = get_all_files(abs_path)
        if not files:
            raise ValueError(f"Directory contains no files to upload: '{path}'")
        tmp_results = []
        for file in files:
            checksum, size = compute_sha256_and_length(file)

            if os.path.isdir(path):
                rel_file = os.path.relpath(file, abs_path).replace(os.sep, "/")
                remote_webdav_path = posixpath.join(remote_path, basename, rel_file)
            else:
                remote_webdav_path = posixpath.join(remote_path, os.path.basename(file))

            url = urljoin(
                webdav_url.rstrip("/") + "/",
                quote(remote_webdav_path.lstrip("/"), safe="/"),
            )
            tmp_results.append(
                {
                    "filename": os.path.basename(file),
                    "checksum": checksum,
                    "size": size,
                    "url": url,
                }
            )

        dest_subpath = posixpath.join(remote_path.lstrip("/"), basename)
        destination = f"{remote_name}:{dest_subpath}"
        subcommand = "copy" if os.path.isdir(path) else "copyto"
        command = ["rclone", subcommand, abs_path, destination, "--progress"]

        print(f"Upload: {path} → {destination}")
        try:
            subprocess.run(command, check=True)
        except FileNotFoundError as exc:
            raise RuntimeError(
                "rclone not found on PATH. Install rclone and retry."
            ) from exc
        except subprocess.CalledProcessError as exc:
            raise RuntimeError(
                f"Failed to upload '{path}' to '{destination}' "
                f"(rclone exited with status {exc.returncode})"
            ) from exc

        result.extend(tmp_results)
        print("✅ Uploaded successfully.\n")

    return result
