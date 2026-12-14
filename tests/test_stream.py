import glob
from importlib.metadata import version as get_version
import io
import os

import numpy as np
from packaging.version import Version
import pandas as pd
import pytest

import audbackend
import audeer
import audformat
import audiofile

import audb


def create_audio_files(root: str, index: pd.Index, *, sampling_rate=16_000):
    r"""Create audio files.

    Given an index with relative paths,
    and a root folder,
    it will create audio files
    for every entry in the index.

    The audio files have a duration of 1 second,
    and have a constant magnitude of 1.

    Args:
        root: root folder of audio files
        index: name of audio files to create in ``root``
        sampling_rate: sampling rate in Hz

    """
    for file in index:
        path = audeer.path(root, file)
        signal = np.ones((1, sampling_rate))
        audiofile.write(path, signal, sampling_rate)


class TestStreaming:
    r"""Test streaming functionality of audb.

    This test tackles ``audb.stream()``,
    and its returned class ``audb.DatabaseIterator``.

    """

    name = "db"
    """Name of test database."""

    version = "1.0.0"
    """Version of test database."""

    seed = 2
    """Seed for random operations."""

    @pytest.fixture(scope="class", autouse=True, params=["parquet", "csv"])
    def setup(self, request, tmpdir_factory, persistent_repository):
        r"""Publish a database.

        This creates a database,
        consisting of 5 audio files,
        2 misc tables (1 used as scheme labels),
        2 tables (1 fileswise, 1 segmented),
        and 2 splits (1 per table).

        The database is published to a new repository
        for each ``storage_format``,
        and all tests are run for a given ``storage_format``.

        Args:
            request: request fixture to access params
            tmpdir_factory: tmpdir_factory fixture
            persistent_repository: persistent_repository fixture

        """
        storage_format = request.param

        db_root = tmpdir_factory.mktemp("build")

        db = audformat.Database(self.name)

        db.splits["train"] = audformat.Split("train")
        db.splits["test"] = audformat.Split("test")

        # Misc table for scheme labels
        db.schemes["year-of-birth"] = audformat.Scheme("date")
        db["speaker"] = audformat.MiscTable(
            pd.Index([0, 1, 2, 3, 4], name="speaker", dtype="Int64")
        )
        db["speaker"]["year-of-birth"] = audformat.Column(scheme_id="year-of-birth")
        db["speaker"]["year-of-birth"].set([1910, 1920, 1930, 1940, 1950])
        db.schemes["speaker"] = audformat.Scheme("int", labels="speaker")

        # Misc table
        db.schemes["full-name"] = audformat.Scheme("str")
        db["acronym"] = audformat.MiscTable(
            pd.Index(["CCC"], name="acronym", dtype="string")
        )
        db["acronym"]["full-name"] = audformat.Column(scheme_id="full-name")
        db["acronym"]["full-name"].set(["Concordance Correlation Coefficient"])
        db["acronym"]["speaker"] = audformat.Column(scheme_id="speaker")
        db["acronym"]["speaker"].set([0])

        # Filewise table
        db.schemes["quality"] = audformat.Scheme("int", labels=[1, 2, 3])
        index = audformat.filewise_index([f"file{n}.wav" for n in range(5)])
        create_audio_files(db_root, index)
        db["files"] = audformat.Table(index, split_id="train")
        db["files"]["quality"] = audformat.Column(scheme_id="quality")
        db["files"]["quality"].set([1, 1, 2, 2, 3])
        db["files"]["speaker"] = audformat.Column(scheme_id="speaker")
        db["files"]["speaker"].set([0, 1, 2, 3, 4])

        # Segmented table
        index = audformat.segmented_index(
            files=["file0.wav", "file0.wav", "file1.wav", "file2.wav"],
            starts=[0, 0.5, 0.1, 0.1],
            ends=[0.4, 0.9, 0.8, 0.9],
        )
        db["segments"] = audformat.Table(index, split_id="test")
        db["segments"]["noise"] = audformat.Column()
        db["segments"]["noise"].set(["low", "low", "low", "high"])

        db.save(db_root, storage_format=storage_format)

        # Ensure we start with an empty repository
        # for each storage format
        audeer.rmdir(persistent_repository.host)
        audeer.mkdir(persistent_repository.host, persistent_repository.name)

        audb.publish(db_root, self.version, persistent_repository)

        yield

        # Clean up persistent repository at end
        audeer.rmdir(persistent_repository.host)
        audeer.mkdir(persistent_repository.host, persistent_repository.name)

    @pytest.mark.parametrize("table", ["files", "segments", "speaker", "acronym"])
    @pytest.mark.parametrize("batch_size", [0, 1, 2, 10])
    def test_batch_size(self, table: str, batch_size: int):
        r"""Test table batching.

        If batch size is 0,
        no batch should be returned.
        If batch size is greater than table length,
        a single batch,
        containing the whole table,
        should be returned.

        Args:
            table: table to stream
            batch_size: number of table rows per batch

        """
        db = audb.stream(
            self.name,
            table,
            version=self.version,
            batch_size=batch_size,
            only_metadata=True,
            full_path=False,
            verbose=False,
        )
        batches = [df for df in db]
        # Create expected dataframes from original table
        expected_df = audb.load_table(
            self.name,
            table,
            version=self.version,
            verbose=False,
        )
        if batch_size == 0:
            assert batches == []
        else:
            pd.testing.assert_frame_equal(pd.concat(batches), expected_df)
        if batch_size > len(expected_df):
            assert len(batches) == 1

    @pytest.mark.parametrize("table", ["files", "acronym"])
    @pytest.mark.parametrize("batch_size", [0, 1, 2, 10])
    @pytest.mark.parametrize("buffer_size", [0, 1, 2, 10])
    def test_buffer_size(self, table: str, batch_size: int, buffer_size: int):
        r"""Test buffer size, when shuffling table batches.

        If batch size is 0 or buffer size is 0,
        no batch should be returned.

        Args:
            table: table to stream
            batch_size: number of table rows per batch
            buffer_size: size of buffer to read table,
                before shuffling

        """
        np.random.seed(self.seed)
        db = audb.stream(
            self.name,
            table,
            version=self.version,
            batch_size=batch_size,
            buffer_size=buffer_size,
            shuffle=True,
            only_metadata=True,
            full_path=False,
            verbose=False,
        )
        batches = [df for df in db]
        # Create expected dataframes from original table
        np.random.seed(self.seed)
        expected_df = audb.load_table(
            self.name,
            table,
            version=self.version,
            verbose=False,
        )
        if batch_size == 0 or buffer_size == 0:
            assert batches == []
        else:
            df = pd.concat(batches)
            # Ensure data is shuffled (besides a buffer size of 1)
            if buffer_size == 1 or len(df) == 1:
                assert list(df.index) == list(expected_df.index)
            else:
                assert list(df.index) != list(expected_df.index)
            # Ensure all index entries appear in shuffled batches
            assert sorted(list(df.index)) == sorted(list(expected_df.index))

    @pytest.mark.parametrize(
        "table, expected_tables, expected_schemes, expected_splits",
        [
            ("speaker", ["speaker"], ["year-of-birth"], []),
            (
                "acronym",
                ["acronym", "speaker"],
                ["year-of-birth", "full-name", "speaker"],
                [],
            ),
            (
                "files",
                ["files", "speaker"],
                ["year-of-birth", "quality", "speaker"],
                ["train"],
            ),
            ("segments", ["segments"], [], ["test"]),
        ],
    )
    def test_db_cleanup(
        self,
        table: str,
        expected_tables: list,
        expected_schemes: list,
        expected_splits: list,
    ):
        r"""Test removal of non-selected tables, schemes, and splits.

        The database object (``audb.DatabaseIterator``),
        should not contain unneeded tables, schemes, or splits.
        If a misc table is used as scheme labels
        in a scheme of the requested table,
        it and its schemes,
        will also be part of the database object.

        Args:
            table: table to stream
            expected_tables: expected tables in database
            expected_schemes: expected schemes in table
            expected_splits: expected splits in database

        """
        db = audb.stream(
            self.name,
            table,
            version=self.version,
            only_metadata=True,
            verbose=False,
        )
        assert sorted(list(db.tables) + list(db.misc_tables)) == sorted(expected_tables)
        assert list(db.schemes) == sorted(expected_schemes)
        assert list(db.splits) == expected_splits

    @pytest.mark.parametrize("full_path", [False, True])
    def test_full_path(self, full_path: bool):
        r"""Test full path in tables.

        Args:
            full_path: if ``True``,
                the path to media files
                should start with ``db.root``

        """
        db = audb.stream(
            self.name,
            "files",
            only_metadata=True,
            full_path=full_path,
            verbose=False,
        )
        df = next(db)
        path = df.index[0]
        if full_path:
            assert path == os.path.join(db.root, "file0.wav")
        else:
            assert path == "file0.wav"

    @pytest.mark.parametrize(
        "table, map",
        [
            ("acronym", {"speaker": "year-of-birth"}),
            ("acronym", {"speaker": ["year-of-birth", "speaker"]}),
            ("acronym", {"speaker": ["speaker", "year-of-birth"]}),
            ("files", {"speaker": "year-of-birth"}),
        ],
    )
    def test_map(self, table: str, map: dict):
        r"""Test mapping of scheme labels.

        Args:
            table: table to stream
            map: mapping of column with scheme labels

        """
        db = audb.stream(
            self.name,
            table,
            version=self.version,
            map=map,
            batch_size=16,
            only_metadata=True,
            verbose=False,
        )
        df = next(db)
        expected_df = audb.load_table(
            self.name,
            table,
            version=self.version,
            map=map,
            verbose=False,
        )
        if table == "files":
            expected_df.index = pd.Index(
                [os.path.join(db.root, path) for path in expected_df.index],
                dtype=df.index.dtype,
                name=expected_df.index.name,
            )
        pd.testing.assert_frame_equal(df, expected_df)

    @pytest.mark.parametrize("full_path", [False, True])
    def test_map_format(self, full_path: bool):
        r"""Test file extension in index when mapping scheme labels.

        When requesting a different file format,
        the file extension in the index of the table
        has to be updated
        independent of the ``map`` argument.
        """
        map = {"speaker": "year-of-birth"}
        db = audb.stream(
            self.name,
            "files",
            version=self.version,
            map=map,
            batch_size=16,
            only_metadata=True,
            format="flac",
            full_path=full_path,
            verbose=False,
        )
        df = next(db)
        expected_df = audb.load_table(
            self.name,
            "files",
            version=self.version,
            map=map,
            verbose=False,
        )
        expected_files = [f"file{n}.flac" for n in range(5)]
        if full_path:
            expected_files = [os.path.join(db.root, file) for file in expected_files]
        expected_df.index = pd.Index(
            expected_files,
            dtype=df.index.dtype,
            name=expected_df.index.name,
        )
        pd.testing.assert_frame_equal(df, expected_df)

    @pytest.mark.parametrize(
        "only_metadata, table, expected_number_of_media_files",
        [
            (True, "files", 5),
            (False, "files", 5),
            (True, "segments", 3),
            (False, "segments", 3),
            (True, "acronym", 0),
            (False, "acronym", 0),
            (True, "speaker", 0),
            (False, "speaker", 0),
        ],
    )
    def test_only_metadata(
        self,
        only_metadata: bool,
        table: str,
        expected_number_of_media_files: int,
    ):
        r"""Test streaming with and without media files.

        Args:
            only_metadata: if ``True``,
                only the table should be streamed
            table: table to stream
            expected_number_of_media_files: expected number of downloaded media files

        """
        db = audb.stream(
            self.name,
            table,
            version=self.version,
            only_metadata=only_metadata,
            verbose=False,
        )
        next(db)
        assert len(db.files) == expected_number_of_media_files
        if not only_metadata:
            for file in db.files:
                assert os.path.exists(file)

    @pytest.mark.parametrize("shuffle", [False, True])
    @pytest.mark.parametrize("table", ["files", "segments", "speaker", "acronym"])
    def test_shuffle(self, shuffle: bool, table: str):
        r"""Test table batch shuffling.

        Args:
            shuffle: if returned table rows should be shuffled
            table: table to stream

        """
        np.random.seed(self.seed)
        db = audb.stream(
            self.name,
            table,
            version=self.version,
            batch_size=16,
            buffer_size=16,
            shuffle=shuffle,
            only_metadata=True,
            full_path=False,
            verbose=False,
        )
        df = next(db)
        # Create expected dataframe from original table
        np.random.seed(self.seed)
        expected_df = audb.load_table(
            self.name,
            table,
            version=self.version,
            verbose=False,
        )
        if shuffle:
            expected_df = expected_df.sample(frac=1)
        pd.testing.assert_frame_equal(df, expected_df)

    def test_string_dtype_na_value(self):
        r"""Test that string columns use pd.NA as NA value.

        In pandas 3.0, the default NA value for StringDtype
        changed from pd.NA to np.nan.
        This test ensures we explicitly set pd.NA
        to maintain consistent behavior across pandas versions.

        """
        db = audb.stream(
            self.name,
            "acronym",  # has index and column with dtype="string"
            version=self.version,
            batch_size=16,
            only_metadata=True,
            verbose=False,
        )
        df = next(db)

        # Check index dtype
        index_dtype = df.index.dtype
        assert isinstance(index_dtype, pd.StringDtype)

        # Check column dtype ("full-name" has scheme "str")
        column_dtype = df["full-name"].dtype
        assert isinstance(column_dtype, pd.StringDtype)

        # In pandas >= 3.0, verify na_value is pd.NA (not np.nan)
        if Version(get_version("pandas")) >= Version("3"):
            assert index_dtype.na_value is pd.NA
            assert column_dtype.na_value is pd.NA

    @pytest.mark.parametrize(
        "table, error, error_msg",
        [
            (
                "non-existent",
                ValueError,
                "Could not find the table 'non-existent' in db v1.0.0",
            ),
        ],
    )
    def test_errors(self, table: str, error, error_msg: str):
        with pytest.raises(error, match=error_msg):
            audb.stream(
                self.name,
                table,
                version=self.version,
                verbose=False,
            )


def test_database_iterator_error():
    db = audformat.Database("db")
    db["some"] = audformat.Table()
    table = "some"
    error_msg = "Can't instantiate abstract class DatabaseIterator"
    with pytest.raises(TypeError, match=error_msg):
        audb.DatabaseIterator(
            db,
            table,
            version=None,
            map=None,
            batch_size=16,
            shuffle=False,
            buffer_size=100_000,
            only_metadata=False,
            bit_depth=None,
            channels=None,
            format=None,
            mixdown=False,
            sampling_rate=None,
            full_path=False,
            cache_root=None,
            num_workers=1,
            verbose=False,
        )


def test_stream_mixed_media_format(tmpdir, repository):
    r"""Stream mixed-media database with format flavor.

    Only audio media is converted to the requested format,
    non-audio media is stored under its original name.
    The index of streamed tables needs to match the stored files,
    see https://github.com/audeering/audb/issues/583

    """
    audio_file = "file0.wav"
    text_file = "file1.json"

    db_root = audeer.mkdir(tmpdir, "build")
    db = audformat.Database("mixed-media")
    index = audformat.filewise_index([audio_file, text_file])
    create_audio_files(db_root, audformat.filewise_index([audio_file]))
    with open(os.path.join(db_root, text_file), "w") as fp:
        fp.write('{"transcription": "hello"}\n')
    db["files"] = audformat.Table(index)
    db.save(db_root)
    audb.publish(db_root, "1.0.0", repository)

    db = audb.stream(
        "mixed-media",
        "files",
        version="1.0.0",
        format="flac",
        verbose=False,
    )
    df = next(db)
    expected_files = [
        os.path.join(db.root, audeer.replace_file_extension(audio_file, "flac")),
        os.path.join(db.root, text_file),
    ]
    assert list(df.index) == expected_files
    for path in expected_files:
        assert os.path.exists(path)


@pytest.fixture
def parquet_db(tmpdir, repository) -> str:
    r"""Publish a database with a filewise table stored as PARQUET file.

    Returns:
        name of database

    """
    name = "parquet-db"
    db_root = audeer.mkdir(tmpdir, "build")
    db = audformat.Database(name)
    index = audformat.filewise_index([f"file{n}.wav" for n in range(5)])
    create_audio_files(db_root, index)
    db.schemes["quality"] = audformat.Scheme("int")
    db["files"] = audformat.Table(index)
    db["files"]["quality"] = audformat.Column(scheme_id="quality")
    db["files"]["quality"].set([1, 1, 2, 2, 3])
    db["segments"] = audformat.Table(
        audformat.segmented_index(
            ["file0.wav", "file0.wav", "file1.wav", "file2.wav"],
            [0, 0.5, 0, 0],
            [0.5, 1, 1, 1],
        )
    )
    db.save(db_root, storage_format="parquet")
    audb.publish(db_root, "1.0.0", repository, verbose=False)
    audb.publish(db_root, "2.0.0", repository, previous_version="1.0.0", verbose=False)
    return name


def _stream_all(db: audb.DatabaseIterator) -> pd.DataFrame:
    r"""Concatenate all batches of a stream."""
    return pd.concat(list(db))


def test_stream_table_from_backend(cache, parquet_db):
    r"""Stream PARQUET table directly from backend.

    If the table is not in cache,
    it should not be downloaded,
    but read in batches from the backend,
    see https://github.com/audeering/audb/issues/600

    """
    db = audb.stream(
        parquet_db,
        "files",
        version="1.0.0",
        batch_size=2,
        only_metadata=True,
        full_path=False,
        verbose=False,
    )
    assert isinstance(db, audb.core.stream.DatabaseIteratorParquet)
    assert db._file is not None
    df = _stream_all(db)
    assert db._file.closed
    assert not os.path.exists(os.path.join(db.root, "db.files.parquet"))

    # Header is in cache, but table is still streamed from backend
    db2 = audb.stream(
        parquet_db,
        "files",
        version="1.0.0",
        batch_size=2,
        only_metadata=True,
        full_path=False,
        verbose=False,
    )
    assert db2._file is not None
    pd.testing.assert_frame_equal(_stream_all(db2), df)
    assert not os.path.exists(os.path.join(db.root, "db.files.parquet"))

    expected = audb.load(
        parquet_db,
        version="1.0.0",
        only_metadata=True,
        full_path=False,
        verbose=False,
    )["files"].get()
    pd.testing.assert_frame_equal(df, expected)

    # Table in cache is not streamed from backend
    db = audb.stream(
        parquet_db,
        "files",
        version="1.0.0",
        batch_size=2,
        only_metadata=True,
        full_path=False,
        verbose=False,
    )
    assert db._file is None
    pd.testing.assert_frame_equal(_stream_all(db), expected)

    # Table in cache of other version is copied
    db = audb.stream(
        parquet_db,
        "files",
        version="2.0.0",
        batch_size=2,
        only_metadata=True,
        full_path=False,
        verbose=False,
    )
    assert db._file is None
    assert os.path.exists(os.path.join(db.root, "db.files.parquet"))
    pd.testing.assert_frame_equal(_stream_all(db), expected)


def test_stream_table_cached_while_waiting_for_lock(cache, parquet_db, monkeypatch):
    r"""Use table cached by another process while waiting for the lock.

    The cache folder is inspected
    before the lock of the cache folder is acquired.
    If another process stores the table in the cache in between,
    the table should be read from the cache,
    and not from the backend.

    """

    def is_empty(path):
        # Simulate another process filling the cache
        # after the cache folder was found empty
        audb.load(
            parquet_db,
            version="1.0.0",
            only_metadata=True,
            verbose=False,
        )
        return True

    monkeypatch.setattr(audb.core.stream, "is_empty", is_empty)
    db = audb.stream(
        parquet_db,
        "files",
        version="1.0.0",
        batch_size=2,
        only_metadata=True,
        full_path=False,
        verbose=False,
    )
    assert os.path.exists(os.path.join(db.root, "db.files.parquet"))
    assert db._file is None
    assert len(_stream_all(db)) == 5


def test_stream_table_from_backend_with_media(cache, parquet_db):
    r"""Stream PARQUET table from backend and load media."""
    db = audb.stream(
        parquet_db,
        "files",
        version="1.0.0",
        batch_size=3,
        verbose=False,
    )
    assert db._file is not None
    df = next(db)
    assert len(df) == 3
    for file in df.index:
        assert os.path.exists(file)
    assert not os.path.exists(os.path.join(db.root, "db.files.parquet"))


def test_stream_table_from_backend_not_supported(cache, parquet_db, monkeypatch):
    r"""Download table if backend does not support random access."""

    def _open_file(self, path):
        raise NotImplementedError()

    monkeypatch.setattr(audbackend.backend.FileSystem, "_open_file", _open_file)
    db = audb.stream(
        parquet_db,
        "files",
        version="1.0.0",
        only_metadata=True,
        verbose=False,
    )
    assert db._file is None
    assert os.path.exists(os.path.join(db.root, "db.files.parquet"))
    assert len(_stream_all(db)) == 5


def test_stream_table_from_backend_error(cache, parquet_db, monkeypatch):
    r"""Raise backend errors when opening the table on the backend."""

    def _open_file(self, path):
        raise OSError("network error")

    monkeypatch.setattr(audbackend.backend.FileSystem, "_open_file", _open_file)
    with pytest.raises(audbackend.BackendError) as ex:
        audb.stream(
            parquet_db,
            "files",
            version="1.0.0",
            only_metadata=True,
            verbose=False,
        )
    assert isinstance(ex.value.exception, OSError)


class _FailingFile(io.FileIO):
    r"""File object that fails reading on request."""

    fail = False

    def readinto(self, buffer):
        if _FailingFile.fail:
            raise OSError("network error")
        return super().readinto(buffer)


@pytest.fixture
def failing_files(monkeypatch) -> list:
    r"""Let file-system backend open files that can fail reading.

    Reading fails
    as long as ``_FailingFile.fail`` is ``True``.

    Returns:
        list of files opened on the backend

    """
    files = []

    def _open_file(self, path):
        file = _FailingFile(self._expand(path))
        files.append(file)
        return file

    monkeypatch.setattr(audbackend.backend.FileSystem, "_open_file", _open_file)
    monkeypatch.setattr(_FailingFile, "fail", False)
    return files


@pytest.mark.parametrize("shuffle", [False, True])
def test_stream_table_from_backend_read_error(
    cache, parquet_db, monkeypatch, failing_files, shuffle
):
    r"""Raise backend errors when reading the table from the backend.

    The table file should be closed,
    and all following iterations
    should raise the error as well,
    instead of signaling the end of the table.

    """
    db = audb.stream(
        parquet_db,
        "files",
        version="1.0.0",
        batch_size=2,
        shuffle=shuffle,
        buffer_size=2,
        only_metadata=True,
        full_path=False,
        verbose=False,
    )
    assert not db._file.closed

    monkeypatch.setattr(_FailingFile, "fail", True)
    with pytest.raises(audbackend.BackendError) as ex:
        next(db)
    assert isinstance(ex.value.exception, OSError)
    assert db._file.closed

    # Error is raised again, even if the backend has recovered
    monkeypatch.setattr(_FailingFile, "fail", False)
    with pytest.raises(audbackend.BackendError) as ex2:
        next(db)
    assert ex2.value is ex.value


def test_stream_table_from_backend_initial_read_error(
    cache, parquet_db, monkeypatch, failing_files
):
    r"""Close table file if its metadata cannot be read from the backend."""
    monkeypatch.setattr(_FailingFile, "fail", True)
    with pytest.raises(audbackend.BackendError) as ex:
        audb.stream(
            parquet_db,
            "files",
            version="1.0.0",
            only_metadata=True,
            verbose=False,
        )
    assert isinstance(ex.value.exception, OSError)
    assert len(failing_files) == 1
    assert failing_files[0].closed


def test_stream_shuffle_duplicated_index(tmpdir, cache, repository, monkeypatch):
    r"""Stream shuffled table with duplicated index entries.

    All rows of the table should be returned.
    ``audb.publish()`` rejects such tables since version 1.2.0,
    so the check is skipped to mimic an older database,
    see https://github.com/audeering/audb/issues/608

    """
    name = "duplicated-index-db"
    db_root = audeer.mkdir(tmpdir, "build")
    db = audformat.Database(name)
    index = audformat.filewise_index(["a.wav", "b.wav", "a.wav", "c.wav"])
    create_audio_files(db_root, index)
    db.schemes["quality"] = audformat.Scheme("int")
    db["files"] = audformat.Table(index)
    db["files"]["quality"] = audformat.Column(scheme_id="quality")
    # Column.set() does not support a duplicated index
    db["files"].df["quality"] = [0, 1, 2, 3]
    db.save(db_root)
    monkeypatch.setattr(
        audb.core.publish, "_check_for_duplicates", lambda *args, **kwargs: None
    )
    audb.publish(db_root, "1.0.0", repository, verbose=False)
    db = audb.stream(
        name,
        "files",
        version="1.0.0",
        batch_size=1,
        buffer_size=4,
        shuffle=True,
        only_metadata=True,
        verbose=False,
    )
    df = _stream_all(db)
    assert sorted(df["quality"]) == [0, 1, 2, 3]


def _tmp_folders(root: str) -> list[str]:
    r"""Temporary folders next to database cache folder."""
    return sorted(glob.glob(os.path.join(os.path.dirname(root), "*~*")))


@pytest.mark.parametrize("table", ["files", "segments"])
def test_stream_cache_media(cache, parquet_db, table):
    r"""Stream media files without storing them in cache."""
    db = audb.stream(
        parquet_db,
        table,
        version="1.0.0",
        batch_size=2,
        cache_media=False,
        verbose=False,
    )
    seen = []
    for df in db:
        if table == "segments":
            files = list(df.index.get_level_values("file").unique())
        else:
            files = list(df.index)
        assert len(_tmp_folders(db.root)) == 1
        tmp_root = _tmp_folders(db.root)[0]
        for file in files:
            assert file.startswith(tmp_root + os.path.sep)
            assert os.path.exists(file)
            # Not stored in cache
            assert not os.path.exists(os.path.join(db.root, os.path.basename(file)))
        # Media of previous batch are removed
        for file in seen:
            if file not in files:
                assert not os.path.exists(file)
        seen = files
    # Temporary folder is removed at the end
    assert _tmp_folders(db.root) == []


def test_stream_cache_media_partly_cached(cache, parquet_db):
    r"""Read media files from cache, if they are already stored there."""
    cached_file = audb.load_media(
        parquet_db, "file1.wav", version="1.0.0", verbose=False
    )[0]
    db = audb.stream(
        parquet_db,
        "files",
        version="1.0.0",
        batch_size=3,
        cache_media=False,
        verbose=False,
    )
    df = next(db)
    tmp_root = _tmp_folders(db.root)[0]
    assert list(df.index) == [
        os.path.join(tmp_root, "file0.wav"),
        cached_file,
        os.path.join(tmp_root, "file2.wav"),
    ]
    for file in df.index:
        assert os.path.exists(file)

    # Next batch removes media of previous batch
    cached_file = audb.load_media(
        parquet_db, "file4.wav", version="1.0.0", verbose=False
    )[0]
    df = next(db)
    assert not os.path.exists(tmp_root)
    tmp_root = _tmp_folders(db.root)[0]
    assert list(df.index) == [os.path.join(tmp_root, "file3.wav"), cached_file]


@pytest.mark.parametrize("format", [None, "flac"])
def test_stream_cache_media_other_version_cached(
    cache, parquet_db, monkeypatch, format
):
    r"""Copy media files from other cached versions of the database.

    Media files missing in the cache of the requested version,
    but available in the cache of another version,
    should be copied from there to the temporary folder,
    without requesting them from the backend.

    """
    ext = format or "wav"
    cached_files = audb.load_media(
        parquet_db,
        ["file0.wav", "file1.wav", "file2.wav"],
        version="1.0.0",
        format=format,
        verbose=False,
    )
    db = audb.stream(
        parquet_db,
        "files",
        version="2.0.0",
        batch_size=3,
        format=format,
        cache_media=False,
        verbose=False,
    )

    backend_files = []
    get_media_from_backend = audb.core.stream._get_media_from_backend

    def track_backend(name, media, *args, **kwargs):
        backend_files.extend(media)
        return get_media_from_backend(name, media, *args, **kwargs)

    monkeypatch.setattr(audb.core.stream, "_get_media_from_backend", track_backend)

    # All media files of batch are available in other version
    df = next(db)
    assert backend_files == []
    assert len(_tmp_folders(db.root)) == 1
    tmp_root = _tmp_folders(db.root)[0]
    assert list(df.index) == [
        os.path.join(tmp_root, f"file{n}.{ext}") for n in range(3)
    ]
    for file in df.index:
        assert os.path.exists(file)
        # Not stored in cache of requested version
        assert not os.path.exists(os.path.join(db.root, os.path.basename(file)))
    # Other version is not changed
    for file in cached_files:
        assert os.path.exists(file)

    # Remaining media files are requested from backend
    df = next(db)
    assert backend_files == ["file3.wav", "file4.wav"]
    assert not os.path.exists(tmp_root)
    tmp_root = _tmp_folders(db.root)[0]
    assert list(df.index) == [
        os.path.join(tmp_root, f"file{n}.{ext}") for n in range(3, 5)
    ]
    for file in df.index:
        assert os.path.exists(file)

    with pytest.raises(StopIteration):
        next(db)
    assert _tmp_folders(db.root) == []


def test_stream_cache_media_all_cached(cache, parquet_db):
    r"""No temporary folder if all media of a batch are in cache."""
    audb.load(parquet_db, version="1.0.0", verbose=False)
    db = audb.stream(
        parquet_db,
        "files",
        version="1.0.0",
        batch_size=2,
        cache_media=False,
        verbose=False,
    )
    df = next(db)
    assert _tmp_folders(db.root) == []
    for file in df.index:
        assert file.startswith(db.root)


def test_stream_cache_media_flavor(cache, parquet_db):
    r"""Convert media files stored in temporary folder."""
    db = audb.stream(
        parquet_db,
        "files",
        version="1.0.0",
        batch_size=2,
        format="flac",
        sampling_rate=8000,
        cache_media=False,
        verbose=False,
    )
    df = next(db)
    tmp_root = _tmp_folders(db.root)[0]
    assert list(df.index) == [
        os.path.join(tmp_root, "file0.flac"),
        os.path.join(tmp_root, "file1.flac"),
    ]
    for file in df.index:
        assert audiofile.sampling_rate(file) == 8000


def test_stream_cache_media_relative_path(cache, parquet_db):
    r"""Relative paths of media files stored in temporary folder."""
    db = audb.stream(
        parquet_db,
        "files",
        version="1.0.0",
        batch_size=2,
        full_path=False,
        cache_media=False,
        verbose=False,
    )
    df = next(db)
    assert list(df.index) == ["file0.wav", "file1.wav"]
    tmp_root = _tmp_folders(db.root)[0]
    for file in df.index:
        assert os.path.exists(os.path.join(tmp_root, file))


@pytest.fixture
def archive_db(tmpdir, repository) -> str:
    r"""Publish a database storing all media files in a single archive.

    Returns:
        name of database

    """
    name = "archive-db"
    db_root = audeer.mkdir(tmpdir, "build")
    db = audformat.Database(name)
    index = audformat.filewise_index([f"audio/file{n}.wav" for n in range(10)])
    audeer.mkdir(db_root, "audio")
    create_audio_files(db_root, index)
    db.schemes["quality"] = audformat.Scheme("int")
    db["files"] = audformat.Table(index)
    db["files"]["quality"] = audformat.Column(scheme_id="quality")
    db["files"]["quality"].set(range(10))
    db.save(db_root, storage_format="parquet")
    audb.publish(
        db_root,
        "1.0.0",
        repository,
        archives={file: "bundle" for file in index},
        verbose=False,
    )
    return name


@pytest.mark.parametrize(
    "batch_size, flavor, expected_archive_downloads",
    [
        # Small part of archive requested,
        # extract only requested files from archive on backend
        (2, {}, 0),
        (2, {"format": "flac", "sampling_rate": 8000}, 0),
        # Large part of archive requested,
        # download whole archive
        (5, {}, 2),
        (5, {"format": "flac", "sampling_rate": 8000}, 2),
    ],
)
def test_stream_cache_media_archive(
    cache,
    monkeypatch,
    archive_db,
    batch_size,
    flavor,
    expected_archive_downloads,
):
    r"""Store only requested files of an archive in temporary folder.

    If a batch requests only a small part of the files
    stored in an archive,
    the archive should not be downloaded,
    but only the requested files extracted from it.
    In any case,
    only the requested files should be stored
    in the temporary folder.

    """
    archive_downloads = []
    get_archive = audbackend.interface.Versioned.get_archive

    def spy(self, src_path, *args, **kwargs):
        archive_downloads.append(src_path)
        return get_archive(self, src_path, *args, **kwargs)

    monkeypatch.setattr(audbackend.interface.Versioned, "get_archive", spy)

    db = audb.stream(
        archive_db,
        "files",
        version="1.0.0",
        batch_size=batch_size,
        cache_media=False,
        verbose=False,
        **flavor,
    )
    ext = flavor.get("format", "wav")
    sampling_rate = flavor.get("sampling_rate", 16000)
    n = 0
    for df in db:
        tmp_root = _tmp_folders(db.root)[0]
        expected_files = [
            os.path.join(tmp_root, "audio", f"file{m}.{ext}")
            for m in range(n, n + batch_size)
        ]
        assert list(df.index) == expected_files
        assert audeer.list_file_names(tmp_root, recursive=True) == expected_files
        for file in expected_files:
            signal, fs = audiofile.read(file)
            assert fs == sampling_rate
            assert signal.shape == (sampling_rate,)
        n += batch_size
    assert n == 10
    assert len(archive_downloads) == expected_archive_downloads
    assert _tmp_folders(db.root) == []


def test_load_media_archive(cache, archive_db):
    r"""Store all files of an archive in cache when loading media."""
    files = audb.load_media(
        archive_db,
        "audio/file0.wav",
        version="1.0.0",
        verbose=False,
    )
    assert len(files) == 1
    audio_root = os.path.dirname(files[0])
    assert audeer.list_file_names(audio_root, basenames=True) == [
        f"file{n}.wav" for n in range(10)
    ]


def test_stream_cache_media_garbage_collected(cache, parquet_db):
    r"""Remove temporary folder if iterator is garbage collected."""
    db = audb.stream(
        parquet_db,
        "files",
        version="1.0.0",
        batch_size=2,
        cache_media=False,
        verbose=False,
    )
    next(db)
    root = db.root
    assert len(_tmp_folders(root)) == 1
    del db
    assert _tmp_folders(root) == []


def test_stream_cache_media_backend_error(cache, parquet_db, monkeypatch):
    r"""Remove all temporary folders if loading media from backend fails."""

    def get_archive(self, *args, **kwargs):
        # Leave a file in the temporary download folder,
        # to mimic an interrupted download
        tmp_root = kwargs["tmp_root"]
        audeer.touch(tmp_root, "partial-download")
        raise RuntimeError("backend failure")

    monkeypatch.setattr(audbackend.interface.Versioned, "get_archive", get_archive)

    db = audb.stream(
        parquet_db,
        "files",
        version="1.0.0",
        batch_size=2,
        cache_media=False,
        verbose=False,
    )
    root = db.root
    with pytest.raises(RuntimeError, match="backend failure"):
        next(db)
    # Intermediate folder used during download is removed directly
    assert [folder for folder in _tmp_folders(root) if folder.endswith("~")] == []
    del db
    assert _tmp_folders(root) == []
