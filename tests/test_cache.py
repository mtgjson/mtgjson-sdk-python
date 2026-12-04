"""Tests for the cache manager."""

import json
import threading
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

import httpx
import pytest

from mtgjson_sdk.cache import CacheManager
from mtgjson_sdk.config import PARQUET_FILES


def test_cache_dir_created(tmp_path):
    cache_dir = tmp_path / "test_cache"
    cache = CacheManager(cache_dir, offline=True)
    assert cache_dir.exists()
    cache.close()


def test_file_version_none(tmp_path):
    cache = CacheManager(tmp_path / "cache", offline=True)
    assert cache._file_version("parquet/cards.parquet") is None
    cache.close()


def test_save_and_read_file_version(tmp_path):
    cache = CacheManager(tmp_path / "cache", offline=True)
    cache._save_file_version("parquet/cards.parquet", "5.2.2+20250101")
    cache._save_file_version("parquet/sets.parquet", "5.2.2+20250102")
    assert cache._file_version("parquet/cards.parquet") == "5.2.2+20250101"
    assert cache._file_version("parquet/sets.parquet") == "5.2.2+20250102"
    assert json.loads((cache.cache_dir / "versions.json").read_text()) == {
        "parquet/cards.parquet": "5.2.2+20250101",
        "parquet/sets.parquet": "5.2.2+20250102",
    }
    cache.close()


def test_corrupt_manifest_treated_as_empty(tmp_path):
    cache = CacheManager(tmp_path / "cache", offline=True)
    (cache.cache_dir / "versions.json").write_text("{not json", encoding="utf-8")
    assert cache._file_version("parquet/cards.parquet") is None
    cache.close()


def test_not_stale_when_offline(tmp_path):
    cache = CacheManager(tmp_path / "cache", offline=True)
    (cache.cache_dir / "Meta.json").write_text("{}", encoding="utf-8")
    # Offline mode can't check remote, so assumes fresh
    assert cache.is_stale() is False
    cache.close()


def test_clear(tmp_path):
    cache_dir = tmp_path / "cache"
    cache = CacheManager(cache_dir, offline=True)
    cache._save_file_version("Meta.json", "test")
    assert (cache_dir / "versions.json").exists()
    cache.clear()
    assert not (cache_dir / "versions.json").exists()
    assert cache_dir.exists()  # Dir recreated
    cache.close()


# === Per-file versioning tests ===


class FakeCDN:
    """In-process CDN: serves Meta.json and stamps every data file with the
    version that was current when it was served."""

    def __init__(self, version: str) -> None:
        self.version = version
        self.hits: Counter[str] = Counter()
        self.fail: set[str] = set()
        self._lock = threading.Lock()

    def _handle(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path.removeprefix("/api/v5/")
        with self._lock:
            self.hits[path] += 1
        if path in self.fail:
            return httpx.Response(500)
        if path == "Meta.json":
            return httpx.Response(200, json={"data": {"version": self.version}})
        return httpx.Response(200, content=f"{path}@{self.version}".encode())

    def cache(self, cache_dir, **kwargs) -> CacheManager:
        cache = CacheManager(cache_dir, **kwargs)
        cache._client = httpx.Client(transport=httpx.MockTransport(self._handle))
        return cache


VIEWS = ["cards", "card_identifiers", "sets"]


def _content(cache: CacheManager, view: str) -> str:
    return (cache.cache_dir / PARQUET_FILES[view]).read_text()


def _expected(view: str, version: str) -> str:
    return f"{PARQUET_FILES[view]}@{version}"


def test_stale_cache_redownloads_every_file(tmp_path):
    """A fresh process on a stale cache re-downloads every requested file,
    not just the first one."""
    cdn = FakeCDN("5.2.0+20260101")
    first = cdn.cache(tmp_path)
    for view in VIEWS:
        first.ensure_parquet(view)
    first.close()

    cdn.version = "5.2.0+20260102"
    cache = cdn.cache(tmp_path)  # new process: no cached remote version
    assert cache.is_stale() is True
    for view in VIEWS:
        cache.ensure_parquet(view)

    for view in VIEWS:
        assert _content(cache, view) == _expected(view, "5.2.0+20260102")
        assert cdn.hits[PARQUET_FILES[view]] == 2
    assert cache.is_stale() is False
    cache.close()


def test_reset_remote_version_rechecks_per_file(tmp_path):
    """The remote version is cached until reset; afterwards each file is
    checked individually and current files are not re-fetched."""
    cdn = FakeCDN("v1")
    cache = cdn.cache(tmp_path)
    for view in VIEWS:
        cache.ensure_parquet(view)

    cdn.version = "v2"
    assert cache.is_stale() is False  # still comparing against cached "v1"
    cache.reset_remote_version()
    assert cache.is_stale() is True

    # Refreshing one file must leave the others stale.
    cache.ensure_parquet("cards")
    assert cache.is_stale() is True
    assert _content(cache, "cards") == _expected("cards", "v2")
    assert _content(cache, "sets") == _expected("sets", "v1")

    for _ in range(2):  # second pass: already current, no extra downloads
        for view in VIEWS:
            cache.ensure_parquet(view)
    for view in VIEWS:
        assert _content(cache, view) == _expected(view, "v2")
        assert cdn.hits[PARQUET_FILES[view]] == 2
    assert cache.is_stale() is False
    cache.close()


def test_legacy_version_file_is_not_trusted(tmp_path):
    """A cache written by an older SDK only has the shared version.txt,
    which cannot say which files are current: each file is re-fetched once."""
    cdn = FakeCDN("v2")
    (tmp_path / "parquet").mkdir()
    for view in VIEWS:
        (tmp_path / PARQUET_FILES[view]).write_text(_expected(view, "v1"))
    (tmp_path / "version.txt").write_text("v2")

    cache = cdn.cache(tmp_path)
    for view in VIEWS:
        cache.ensure_parquet(view)
        assert _content(cache, view) == _expected(view, "v2")
    assert (tmp_path / "version.txt").read_text() == "v2"  # left untouched
    cache.close()


def test_empty_cache_is_not_stale(tmp_path):
    cache = FakeCDN("v1").cache(tmp_path)
    assert cache.is_stale() is False
    cache.close()


def test_failed_download_stays_stale(tmp_path):
    """A failed refresh must not mark the file as current."""
    cdn = FakeCDN("v1")
    cache = cdn.cache(tmp_path)
    cache.ensure_parquet("cards")

    cdn.version = "v2"
    cache.reset_remote_version()
    cdn.fail.add(PARQUET_FILES["cards"])

    with pytest.raises(httpx.HTTPStatusError):
        cache.ensure_parquet("cards")
    assert cache.is_stale() is True
    assert _content(cache, "cards") == _expected("cards", "v1")  # old copy intact
    cache.close()


def test_offline_uses_cached_files(tmp_path):
    cdn = FakeCDN("v1")
    online = cdn.cache(tmp_path)
    online.ensure_parquet("cards")
    online.close()
    cdn.version = "v2"

    cache = cdn.cache(tmp_path, offline=True)
    cache.ensure_parquet("cards")
    assert _content(cache, "cards") == _expected("cards", "v1")
    with pytest.raises(FileNotFoundError):
        cache.ensure_parquet("sets")
    assert cdn.hits["Meta.json"] == 1  # none while offline
    cache.close()


def test_concurrent_ensure_downloads_once(tmp_path):
    cdn = FakeCDN("v1")
    cache = cdn.cache(tmp_path)
    with ThreadPoolExecutor(max_workers=12) as pool:
        list(pool.map(cache.ensure_parquet, VIEWS * 8))
    for view in VIEWS:
        assert _content(cache, view) == _expected(view, "v1")
    assert cache.is_stale() is False
    cache.close()


class _CountingLock:
    """Lock wrapper that counts acquisitions, to observe thread progress."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.acquired = threading.Semaphore(0)

    def __enter__(self):
        self._lock.acquire()
        self.acquired.release()

    def __exit__(self, *exc):
        self._lock.release()


def test_waiter_sees_download_failure(tmp_path):
    """A thread waiting on another thread's download gets its error rather
    than a path to a file that was never written."""
    cache = FakeCDN("v1").cache(tmp_path)
    lock = cache._in_flight_lock = _CountingLock()
    release = threading.Event()
    calls = []

    def slow_failing_download(name, dest):
        calls.append(name)
        release.wait(5)
        raise OSError("boom")

    cache._download_file = slow_failing_download
    with ThreadPoolExecutor(max_workers=2) as pool:
        owner = pool.submit(cache.ensure_parquet, "cards")
        assert lock.acquired.acquire(timeout=5)  # owner registered the download
        waiter = pool.submit(cache.ensure_parquet, "cards")
        assert lock.acquired.acquire(timeout=5)  # waiter found it in flight
        release.set()
        with pytest.raises(OSError, match="boom"):
            owner.result(5)
        with pytest.raises(OSError, match="boom"):
            waiter.result(5)
    assert calls == [PARQUET_FILES["cards"]]  # the waiter never downloaded
    cache.close()


# === Corrupt file recovery tests ===


def test_load_json_corrupt_removed(tmp_path):
    """Corrupt JSON file is deleted and FileNotFoundError raised."""
    cache = CacheManager(tmp_path / "cache", offline=True)
    corrupt_path = cache.cache_dir / "Meta.json"
    corrupt_path.write_bytes(b"\x00\xff\xfe invalid json bytes")

    with pytest.raises(FileNotFoundError, match="corrupt"):
        cache.load_json("meta")

    # File should have been removed
    assert not corrupt_path.exists()
    cache.close()


def test_load_json_corrupt_gzip_removed(tmp_path):
    """Corrupt .gz file is deleted and FileNotFoundError raised."""
    cache = CacheManager(tmp_path / "cache", offline=True)
    # Use a JSON file that's still in JSON_FILES (prices moved to parquet)
    corrupt_path = cache.cache_dir / "Keywords.json"
    corrupt_path.write_bytes(b"this is not valid json at all")

    with pytest.raises(FileNotFoundError, match="corrupt"):
        cache.load_json("keywords")

    assert not corrupt_path.exists()
    cache.close()


def test_load_json_truncated_removed(tmp_path):
    """Truncated JSON file is deleted and FileNotFoundError raised."""
    cache = CacheManager(tmp_path / "cache", offline=True)
    truncated_path = cache.cache_dir / "Meta.json"
    truncated_path.write_text('{"data": {', encoding="utf-8")

    with pytest.raises(FileNotFoundError, match="corrupt"):
        cache.load_json("meta")

    assert not truncated_path.exists()
    cache.close()
