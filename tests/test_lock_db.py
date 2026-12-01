import contextlib
import os
import sys
import time

import filelock
import pytest

import audbackend
import audeer
import audformat.testing

import audb


DB_NAME = "test_lock"


class SlowFileSystem(audbackend.backend.FileSystem):
    r"""Emulate a slow file system.

    Introduces a short delay when getting a file from the backend.
    This ensures that timeouts are reached in the tests.

    """

    def _get_file(self, *args):
        time.sleep(0.1)
        super()._get_file(*args)


audb.Repository.register("slow-file-system", SlowFileSystem)


class CrashFileSystem(audbackend.backend.FileSystem):
    r"""Emulate a file system that crashes.

    Raises an exception when getting a file from the backend.

    """

    def _get_file(self, *args):
        raise RuntimeError()


audb.Repository.register("crash-file-system", CrashFileSystem)


def _get_config():
    """Return current audb config for passing to child processes.

    With ``"spawn"`` or ``"forkserver"`` start methods,
    child processes don't inherit the parent's memory.
    This captures the current config so it can be passed as arguments.

    """
    assert audb.config.REPOSITORIES, (
        "audb.config.REPOSITORIES must contain at least one repository"
    )
    repo = audb.config.REPOSITORIES[0]
    return {
        "cache_root": str(audb.config.CACHE_ROOT),
        "shared_cache_root": str(audb.config.SHARED_CACHE_ROOT),
        "repo_name": repo.name,
        "repo_host": str(repo.host),
        "repo_backend": repo.backend,
    }


@contextlib.contextmanager
def _applied_config(config):
    """Apply audb config and restore previous values on exit.

    When workers run in threads (``multiprocessing=False``),
    ``_apply_config()`` mutates the parent process' global state.
    This context manager restores the previous config on exit
    to avoid cross-test interference.

    """
    previous_cache_root = audb.config.CACHE_ROOT
    previous_shared_cache_root = audb.config.SHARED_CACHE_ROOT
    previous_repositories = audb.config.REPOSITORIES

    audb.config.CACHE_ROOT = config["cache_root"]
    audb.config.SHARED_CACHE_ROOT = config["shared_cache_root"]
    audb.config.REPOSITORIES = [
        audb.Repository(
            name=config["repo_name"],
            host=config["repo_host"],
            backend=config["repo_backend"],
        )
    ]
    try:
        yield
    finally:
        audb.config.CACHE_ROOT = previous_cache_root
        audb.config.SHARED_CACHE_ROOT = previous_shared_cache_root
        audb.config.REPOSITORIES = previous_repositories


def lock_paths(cache):
    r"""Return list of lock file locations.

    Lock files are stored next to the locked folder,
    e.g. the lock for ``cache/DB_NAME/version``
    is at ``cache/DB_NAME/.version.lock``.

    """
    paths = []
    for version in audb.versions(DB_NAME):
        paths.append(
            audeer.path(
                cache,
                DB_NAME,
                f".{version}.lock",
            )
        )
        paths.append(
            audeer.path(
                cache,
                DB_NAME,
                version,
                f".{audb.Flavor().short_id}.lock",
            )
        )
    return paths


def lock_is_held(path):
    r"""Return ``True`` if the lock file is currently held.

    With :class:`filelock.FileLock` the lock file is not removed
    on release,
    so a leftover file does not indicate a held lock.
    We instead try to acquire the lock to check whether it is held.

    """
    if not os.path.exists(path):
        return False
    lock = filelock.FileLock(path, timeout=0)
    try:
        lock.acquire()
        lock.release()
        return False
    except filelock.Timeout:
        return True


@pytest.fixture(
    scope="function",
    autouse=True,
)
def assert_locks_are_released():
    r"""Tests that no lock is left held (leaked) by a test."""
    assert not any(
        [lock_is_held(path) for path in lock_paths(audb.default_cache_root())]
    )
    yield
    assert not any(
        [lock_is_held(path) for path in lock_paths(audb.default_cache_root())]
    )


@pytest.fixture(
    scope="function",
    autouse=True,
)
def set_repositories(persistent_repository, request):
    r"""Access module wide repository with custom backends."""
    audb.config.REPOSITORIES = [
        audb.Repository(
            name=persistent_repository.name,
            host=persistent_repository.host,
            backend=request.param,
        ),
    ]


@pytest.fixture(
    scope="module",
    autouse=True,
)
def dbs(tmpdir_factory, persistent_repository):
    r"""Publish databases.

    This publishes a database with the name ``DB_NAME``
    and the versions 1.0.0 and 2.0.0
    to a module wide repository.

    """
    db_root = tmpdir_factory.mktemp("db")

    # create db

    db = audformat.testing.create_db(minimal=True)
    db.name = DB_NAME
    db.schemes["scheme"] = audformat.Scheme()
    audformat.testing.add_table(
        db,
        "table",
        "filewise",
        num_files=[0, 1, 2],
    )
    db.attachments["file"] = audformat.Attachment("extra/file.txt")
    db.attachments["folder"] = audformat.Attachment("extra/folder")
    audeer.mkdir(db_root, "extra/folder/sub-folder")
    for file in [
        "extra/file.txt",
        "extra/folder/file1.txt",
        "extra/folder/file2.txt",
        "extra/folder/sub-folder/file3.txt",
    ]:
        with open(audeer.path(db_root, file), "w") as fp:
            fp.write("Some text")
    db.save(db_root)
    audformat.testing.create_audio_files(db)

    # publish 1.0.0

    audb.publish(
        db_root,
        "1.0.0",
        persistent_repository,
        verbose=False,
    )

    # publish 2.0.0

    audformat.testing.add_table(
        db,
        "empty",
        "filewise",
        num_files=0,
    )
    db.save(db_root)
    audb.publish(
        db_root,
        "2.0.0",
        persistent_repository,
        previous_version="1.0.0",
        verbose=False,
    )


def load_deps(config):
    with _applied_config(config):
        return audb.dependencies(
            DB_NAME,
            version="1.0.0",
        )


@pytest.mark.parametrize(
    "set_repositories",
    ["slow-file-system"],
    indirect=True,
)
@pytest.mark.parametrize(
    "multiprocessing",
    [
        False,
        True,
    ],
)
@pytest.mark.parametrize(
    "num_workers",
    [
        10,
    ],
)
def test_lock_dependencies(
    set_repositories,
    multiprocessing,
    num_workers,
):
    # avoid
    # AttributeError: module pytest has no attribute CACHE_ROOT
    # when multiprocessing=True on Windows and macOS
    if multiprocessing and sys.platform in ["win32", "darwin"]:
        return

    config = _get_config()
    result = audeer.run_tasks(
        load_deps,
        [([config], {})] * num_workers,
        num_workers=num_workers,
        multiprocessing=multiprocessing,
    )

    assert len(result) == num_workers


def load_header(config):
    with _applied_config(config):
        return audb.info.header(
            DB_NAME,
            version="1.0.0",
        )


@pytest.mark.parametrize(
    "set_repositories",
    ["slow-file-system"],
    indirect=True,
)
@pytest.mark.parametrize(
    "multiprocessing",
    [
        False,
        True,
    ],
)
@pytest.mark.parametrize(
    "num_workers",
    [
        10,
    ],
)
def test_lock_header(set_repositories, multiprocessing, num_workers):
    # avoid
    # AttributeError: module pytest has no attribute CACHE_ROOT
    # when multiprocessing=True on Windows and macOS
    if multiprocessing and sys.platform in ["win32", "darwin"]:
        return

    config = _get_config()
    result = audeer.run_tasks(
        load_header,
        [([config], {})] * num_workers,
        num_workers=num_workers,
        multiprocessing=multiprocessing,
    )

    assert len(result) == num_workers


def load_db(config, timeout):
    with _applied_config(config):
        return audb.load(
            DB_NAME,
            version="1.0.0",
            timeout=timeout,
            verbose=False,
        )


@pytest.mark.parametrize(
    "set_repositories",
    ["slow-file-system"],
    indirect=True,
)
@pytest.mark.parametrize(
    "multiprocessing",
    [
        False,
        True,
    ],
)
@pytest.mark.parametrize(
    "num_workers, timeout, expected",
    [
        (2, 9999, 2),
        (2, 0, 1),
    ],
)
def test_lock_load(
    set_repositories,
    multiprocessing,
    num_workers,
    timeout,
    expected,
):
    # avoid
    # AttributeError: module pytest has no attribute CACHE_ROOT
    # when multiprocessing=True on Windows and macOS
    if multiprocessing and sys.platform in ["win32", "darwin"]:
        return

    warns = not multiprocessing and num_workers != expected
    config = _get_config()
    params = [([config, timeout], {})] * num_workers
    if warns:
        with pytest.warns(
            UserWarning,
            match=audb.core.define.TIMEOUT_MSG,
        ):
            result = audeer.run_tasks(
                load_db,
                params,
                num_workers=num_workers,
                multiprocessing=multiprocessing,
            )
    else:
        result = audeer.run_tasks(
            load_db,
            params,
            num_workers=num_workers,
            multiprocessing=multiprocessing,
        )
    result = [x for x in result if x is not None]

    assert len(result) == expected


@pytest.mark.parametrize(
    "set_repositories",
    ["crash-file-system"],
    indirect=True,
)
def test_lock_load_crash(set_repositories):
    with pytest.raises(audbackend.BackendError):
        load_db(_get_config(), -1)


@pytest.mark.parametrize(
    "set_repositories",
    ["slow-file-system"],
    indirect=True,
)
@pytest.mark.parametrize(
    "num_workers, timeout, expected",
    [
        (2, -1, 2),
    ],
)
def test_lock_load_deprecated_timeout(
    set_repositories,
    num_workers,
    timeout,
    expected,
):
    """Test timeout <0 argument."""
    config = _get_config()
    params = [([config, timeout], {})] * num_workers
    msg = (
        "'timeout' values <0 are no longer supported. "
        f"Changing your provided value of {timeout} to {audb.core.define.TIMEOUT}"
    )
    with pytest.warns(UserWarning, match=msg):
        result = audeer.run_tasks(
            load_db,
            params,
            num_workers=num_workers,
        )
    result = [x for x in result if x is not None]
    assert len(result) == expected


@pytest.mark.parametrize(
    "set_repositories",
    ["file-system"],
    indirect=True,
)
def test_lock_load_from_cached_versions(
    persistent_repository,
    set_repositories,
):
    """Test loading fails when cached version folder is locked.

    This test verifies that when the cache folder of a previous version
    is locked (by acquiring the folder lock in the same process),
    loading a new version that needs files from the locked cache fails.

    Uses an explicitly held lock instead of threading to avoid
    failing tests in Github CI runners.

    """
    # ensure immediate timeout if cache folder is locked
    cached_version_timeout = audb.core.define.CACHED_VERSIONS_TIMEOUT
    audb.core.define.CACHED_VERSIONS_TIMEOUT = 0

    # load version 1.0.0
    db_v1 = audb.load(
        DB_NAME,
        version="1.0.0",
        verbose=False,
    )

    # load only header of version 2.0.0 (no tables, no media)
    # This ensures v2.0.0 cache exists but has no content from v1.0.0
    audb.load(
        DB_NAME,
        version="2.0.0",
        tables=[],
        media=[],
        verbose=False,
    )

    # switch to crash backend to ensure remaining files
    # must be copied from version 1.0.0
    audb.config.REPOSITORIES = [
        audb.Repository(
            name=persistent_repository.name,
            host=persistent_repository.host,
            backend="crash-file-system",
        ),
    ]

    # acquire the folder lock of version 1.0.0
    with audb.core.lock.FolderLock(db_v1.root):
        # -> loading from cache fails when locked
        # (v1.0.0 cache is locked, backend crashes)
        with pytest.raises(audbackend.BackendError):
            audb.load(
                DB_NAME,
                version="2.0.0",
                verbose=False,
            )

    # restore original repository (non-crashing backend)
    audb.config.REPOSITORIES = [
        audb.Repository(
            name=persistent_repository.name,
            host=persistent_repository.host,
            backend="file-system",
        ),
    ]

    # -> loading from cache succeeds when unlocked
    audb.load(
        DB_NAME,
        version="2.0.0",
        verbose=False,
    )

    # reset timeout
    audb.core.define.CACHED_VERSIONS_TIMEOUT = cached_version_timeout


@pytest.mark.parametrize(
    "set_repositories",
    ["file-system"],
    indirect=True,
)
def test_lock_load_attachment_from_cached_versions(
    monkeypatch,
    set_repositories,
):
    """Test attachments are loaded from backend when cached version is locked.

    When the cache folder of another version
    of the database is locked,
    the attachments cannot be copied from it.
    Instead of failing,
    they should then be loaded from the backend,
    as it is done for media and table files.

    """
    # ensure immediate timeout if cache folder is locked
    monkeypatch.setattr(audb.core.define, "CACHED_VERSIONS_TIMEOUT", 0)

    # load version 1.0.0
    db_v1 = audb.load(
        DB_NAME,
        version="1.0.0",
        verbose=False,
    )

    # acquire the folder lock of version 1.0.0
    with audb.core.lock.FolderLock(db_v1.root):
        paths = audb.load_attachment(
            DB_NAME,
            "folder",
            version="2.0.0",
            verbose=False,
        )

    assert len(paths) == 3
    for path in paths:
        assert os.path.exists(path)


def load_attachment(config):
    with _applied_config(config):
        return audb.load_attachment(
            DB_NAME,
            "folder",
            version="1.0.0",
            verbose=False,
        )


@pytest.mark.parametrize(
    "set_repositories",
    ["slow-file-system"],
    indirect=True,
)
@pytest.mark.parametrize(
    "multiprocessing",
    [
        False,
        True,
    ],
)
@pytest.mark.parametrize(
    "num_workers",
    [
        4,
    ],
)
def test_lock_load_attachment(
    set_repositories,
    multiprocessing,
    num_workers,
):
    # Avoid
    # AttributeError: module pytest has no attribute CACHE_ROOT
    # when multiprocessing=True on Windows and macOS
    if multiprocessing and sys.platform in ["win32", "darwin"]:
        return

    config = _get_config()
    result = audeer.run_tasks(
        load_attachment,
        [([config], {})] * num_workers,
        num_workers=num_workers,
        multiprocessing=multiprocessing,
    )

    assert len(result) == num_workers


def load_media(config, timeout):
    with _applied_config(config):
        return audb.load_media(
            DB_NAME,
            "audio/001.wav",
            version="1.0.0",
            timeout=timeout,
            verbose=False,
        )


@pytest.mark.parametrize(
    "set_repositories",
    ["slow-file-system"],
    indirect=True,
)
@pytest.mark.parametrize(
    "multiprocessing",
    [
        False,
        True,
    ],
)
@pytest.mark.parametrize(
    "num_workers, timeout, expected",
    [
        (2, 9999, 2),
        (2, 0, 1),
    ],
)
def test_lock_load_media(
    set_repositories,
    multiprocessing,
    num_workers,
    timeout,
    expected,
):
    # avoid
    # AttributeError: module pytest has no attribute CACHE_ROOT
    # when multiprocessing=True on Windows and macOS
    if multiprocessing and sys.platform in ["win32", "darwin"]:
        return

    warns = not multiprocessing and num_workers != expected
    config = _get_config()
    params = [([config, timeout], {})] * num_workers
    if warns:
        with pytest.warns(
            UserWarning,
            match=audb.core.define.TIMEOUT_MSG,
        ):
            result = audeer.run_tasks(
                load_media,
                params,
                num_workers=num_workers,
                multiprocessing=multiprocessing,
            )
    else:
        result = audeer.run_tasks(
            load_media,
            params,
            num_workers=num_workers,
            multiprocessing=multiprocessing,
        )
    result = [x for x in result if x is not None]

    assert len(result) == expected


def load_table(config):
    with _applied_config(config):
        return audb.load_table(
            DB_NAME,
            "table",
            version="1.0.0",
            verbose=False,
        )


@pytest.mark.parametrize(
    "set_repositories",
    ["slow-file-system"],
    indirect=True,
)
@pytest.mark.parametrize(
    "multiprocessing",
    [
        False,
        True,
    ],
)
@pytest.mark.parametrize(
    "num_workers",
    [
        10,
    ],
)
def test_lock_load_table(set_repositories, multiprocessing, num_workers):
    # avoid
    # AttributeError: module pytest has no attribute CACHE_ROOT
    # when multiprocessing=True on Windows and macOS
    if multiprocessing and sys.platform in ["win32", "darwin"]:
        return

    config = _get_config()
    result = audeer.run_tasks(
        load_table,
        [([config], {})] * num_workers,
        num_workers=num_workers,
        multiprocessing=multiprocessing,
    )

    assert len(result) == num_workers
