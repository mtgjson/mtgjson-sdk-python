"""Version-aware CDN download and local file cache manager."""

from __future__ import annotations

import gzip
import json
import logging
import os
import threading
from pathlib import Path
from typing import Any

import httpx

from .config import CDN_BASE, JSON_FILES, META_URL, PARQUET_FILES, default_cache_dir

logger = logging.getLogger("mtgjson_sdk")

#: Per-file version manifest kept in the cache directory. Maps each cached
#: CDN filename to the MTGJSON version it was downloaded at.
VERSIONS_FILE = "versions.json"


class _Download:
    """An in-flight download that other threads can wait on."""

    __slots__ = ("done", "error")

    def __init__(self) -> None:
        self.done = threading.Event()
        self.error: BaseException | None = None


class CacheManager:
    """Downloads and caches MTGJSON data files from the CDN.

    Checks Meta.json for version changes and re-downloads each file whose
    recorded version no longer matches the CDN. Individual files are
    downloaded lazily on first access.
    """

    def __init__(
        self,
        cache_dir: Path | str | None = None,
        *,
        offline: bool = False,
        timeout: float = 120.0,
        on_progress: Any | None = None,
    ) -> None:
        """Create a cache manager.

        Args:
            cache_dir: Directory for cached data files. Defaults to a
                platform-appropriate cache directory.
            offline: If True, never download from CDN (use cached files only).
            timeout: HTTP request timeout in seconds (default 120).
            on_progress: Optional callback
                ``(filename, bytes_downloaded, total_bytes)``
                called during file downloads.
        """
        self.cache_dir = Path(cache_dir) if cache_dir else default_cache_dir()
        self.cache_dir.mkdir(parents=True, exist_ok=True)
        self.offline = offline
        self.timeout = timeout
        self._client: httpx.Client | None = None
        self._remote_version: str | None = None
        self._on_progress = on_progress
        self._in_flight: dict[str, _Download] = {}
        self._in_flight_lock = threading.Lock()
        self._versions_lock = threading.Lock()

    @property
    def client(self) -> httpx.Client:
        """Lazy HTTP client, created on first use."""
        if self._client is None:
            self._client = httpx.Client(timeout=self.timeout, follow_redirects=True)
        return self._client

    def close(self) -> None:
        """Close the HTTP client, if open."""
        if self._client is not None:
            self._client.close()
            self._client = None

    def _load_versions(self) -> dict[str, str]:
        """Read the per-file version manifest.

        A missing or unreadable manifest yields an empty dict, so every
        file is treated as unversioned.
        """
        try:
            data = json.loads(
                (self.cache_dir / VERSIONS_FILE).read_text(encoding="utf-8")
            )
        except (OSError, ValueError):
            return {}
        return data if isinstance(data, dict) else {}

    def _file_version(self, filename: str) -> str | None:
        """Version recorded for a cached file, or None if there is none."""
        return self._load_versions().get(filename)

    def _save_file_version(self, filename: str, version: str) -> None:
        """Record the version a file was downloaded at.

        The manifest is re-read first so entries written by other
        processes are preserved, and replaced atomically.
        """
        path = self.cache_dir / VERSIONS_FILE
        tmp = path.with_suffix(path.suffix + ".tmp")
        with self._versions_lock:
            versions = self._load_versions()
            versions[filename] = version
            try:
                tmp.write_text(
                    json.dumps(versions, indent=2, sort_keys=True), encoding="utf-8"
                )
                os.replace(tmp, path)
            except OSError as e:
                logger.warning("Failed to write cache version manifest: %s", e)
                tmp.unlink(missing_ok=True)

    def remote_version(self) -> str | None:
        """Fetch the current MTGJSON version from Meta.json on the CDN.

        The result is cached until :meth:`reset_remote_version` is called.

        Returns:
            Version string (e.g. ``"5.2.2+20240101"``), or None if
            offline or the CDN is unreachable.
        """
        if self._remote_version:
            return self._remote_version
        if self.offline:
            return None
        try:
            resp = self.client.get(META_URL)
            resp.raise_for_status()
            data = resp.json()
            self._remote_version = data.get("data", {}).get("version") or data.get(
                "meta", {}
            ).get("version")
            return self._remote_version
        except (httpx.HTTPError, KeyError, json.JSONDecodeError):
            logger.warning("Failed to fetch MTGJSON version from CDN")
            return None

    def reset_remote_version(self) -> None:
        """Forget the cached CDN version so the next check re-fetches it."""
        self._remote_version = None

    def is_stale(self) -> bool:
        """Check if any cached data file is out of date compared to the CDN.

        Files that are not cached are ignored (they are downloaded on
        demand), so an empty cache is never stale.

        Returns:
            True if at least one cached file was downloaded at a version
            other than the CDN's current one. False if everything cached
            is up to date or if the CDN version cannot be determined.
        """
        remote = self.remote_version()
        if remote is None:
            return False  # Can't check, assume fresh
        versions = self._load_versions()
        return any(
            versions.get(filename) != remote and (self.cache_dir / filename).exists()
            for filename in (*PARQUET_FILES.values(), *JSON_FILES.values())
        )

    def _download_file(self, filename: str, dest: Path) -> None:
        """Download a single file from the CDN.

        Downloads to a temp file first and renames on success, so an
        interrupted download never leaves a corrupt partial file behind.
        Calls ``on_progress(filename, bytes_downloaded, total_bytes)``
        after each chunk if a progress callback was provided.
        """
        url = f"{CDN_BASE}/{filename}"
        logger.info("Downloading %s", url)
        dest.parent.mkdir(parents=True, exist_ok=True)
        tmp_dest = dest.with_suffix(dest.suffix + ".tmp")
        try:
            with self.client.stream("GET", url) as resp:
                resp.raise_for_status()
                total = int(resp.headers.get("content-length", 0)) or None
                downloaded = 0
                with open(tmp_dest, "wb") as f:
                    for chunk in resp.iter_bytes(chunk_size=65536):
                        f.write(chunk)
                        downloaded += len(chunk)
                        if self._on_progress:
                            self._on_progress(filename, downloaded, total)
            tmp_dest.replace(dest)
        except BaseException:
            # Clean up partial temp file on any error (including KeyboardInterrupt)
            tmp_dest.unlink(missing_ok=True)
            raise

    def _fetch_file(self, filename: str, local_path: Path, version: str | None) -> None:
        """Deduplicated download: if another thread is already downloading
        the same file, block until it finishes (and share its outcome)
        instead of starting a second download. On success the file is
        recorded in the manifest at *version*.
        """
        with self._in_flight_lock:
            download = self._in_flight.get(filename)
            owner = download is None
            if download is None:
                download = self._in_flight[filename] = _Download()

        if not owner:
            # Wait for the in-flight download to finish
            download.done.wait()
            if download.error is not None:
                raise download.error
            return

        try:
            self._download_file(filename, local_path)
            if version:
                self._save_file_version(filename, version)
        except BaseException as e:
            download.error = e
            raise
        finally:
            with self._in_flight_lock:
                self._in_flight.pop(filename, None)
            download.done.set()

    def _ensure(self, kind: str, filename: str) -> Path:
        """Return the local path of a CDN file, downloading it when it is
        missing or when its recorded version differs from the CDN's.

        Staleness is tracked per file, so refreshing one file never marks
        the others as current.
        """
        local_path = self.cache_dir / filename
        exists = local_path.exists()

        if self.offline:
            if exists:
                return local_path
            raise FileNotFoundError(
                f"{kind} file {filename} not cached and offline mode is enabled"
            )

        # The version is captured before downloading: if the CDN publishes a
        # new build mid-download the file is recorded at the older version and
        # simply re-fetched on the next check, never mislabelled as newer.
        remote = self.remote_version()
        stale = remote is not None and self._file_version(filename) != remote

        if not exists or stale:
            self._fetch_file(filename, local_path, remote)
        return local_path

    def ensure_parquet(self, view_name: str) -> Path:
        """Ensure a parquet file is cached locally, downloading if needed.

        Args:
            view_name: Logical view name (e.g. ``"cards"``, ``"sets"``).

        Returns:
            Local filesystem path to the cached parquet file.

        Raises:
            FileNotFoundError: If offline and the file is not cached.
            KeyError: If *view_name* is not a known parquet file.
        """
        return self._ensure("Parquet", PARQUET_FILES[view_name])

    def ensure_json(self, name: str) -> Path:
        """Ensure a JSON file is cached locally, downloading if needed.

        Args:
            name: Logical file name (e.g. ``"meta"``, ``"all_prices_today"``).

        Returns:
            Local filesystem path to the cached JSON file.

        Raises:
            FileNotFoundError: If offline and the file is not cached.
            KeyError: If *name* is not a known JSON file.
        """
        return self._ensure("JSON", JSON_FILES[name])

    def load_json(self, name: str) -> dict:
        """Load and parse a JSON file (handles .gz transparently).

        If the cached file is corrupt (truncated download, disk error),
        it is deleted automatically so the next call re-downloads a fresh copy.

        Args:
            name: Logical file name (e.g. ``"meta"``, ``"keywords"``).

        Returns:
            Parsed JSON as a dict.

        Raises:
            FileNotFoundError: If the file is corrupt (removed) or not cached.
        """
        path = self.ensure_json(name)
        try:
            if path.suffix == ".gz":
                with gzip.open(path, "rt", encoding="utf-8") as f:
                    return json.load(f)
            else:
                return json.loads(path.read_text(encoding="utf-8"))
        except (
            gzip.BadGzipFile,
            EOFError,
            json.JSONDecodeError,
            OSError,
            UnicodeDecodeError,
        ) as e:
            logger.warning("Corrupt cache file %s: %s — removing", path.name, e)
            path.unlink(missing_ok=True)
            raise FileNotFoundError(
                f"Cache file '{path.name}' was corrupt and has been removed. "
                f"Retry to re-download. Original error: {e}"
            ) from e

    def clear(self) -> None:
        """Remove all cached files and recreate the cache directory."""
        import shutil

        if self.cache_dir.exists():
            shutil.rmtree(self.cache_dir)
            self.cache_dir.mkdir(parents=True, exist_ok=True)
