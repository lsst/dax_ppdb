# This file is part of dax_ppdb.
#
# Developed for the LSST Data Management System.
# This product includes software developed by the LSST Project
# (https://www.lsst.org).
# See the COPYRIGHT file at the top-level directory of this distribution
# for details of code ownership.
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU General Public License
# along with this program.  If not, see <https://www.gnu.org/licenses/>.

import io
import unittest
import zipfile
from datetime import UTC, date, datetime
from unittest.mock import MagicMock

from lsst.dax.ppdb.bigquery.export import ChangesExistError, ChangesExporter

_FOLDER = "2026-12-14"
_OBJECTS = f"{_FOLDER}/DiaObject-20261214T093000Z-"
_SOURCES = f"{_FOLDER}/DiaSource-20261214T093000Z-"
_PUBLISHED = "changes/ppdb-changes-2026-12-14.zip"


class _FakeWriter(io.BytesIO):
    """Stand-in for a blob writer, which saves the object only on success."""

    def __init__(self, objects: dict[str, bytes], name: str):
        super().__init__()
        self._objects = objects
        self._name = name

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        if exc_type is None:
            self._objects[self._name] = self.getvalue()
        super().__exit__(exc_type, exc_value, traceback)


class _FakeBlob:
    """In-memory stand-in for a Cloud Storage blob."""

    def __init__(self, bucket: "_FakeBucket", name: str):
        self.bucket = bucket
        self.name = name

    def exists(self) -> bool:
        return self.name in self.bucket.objects

    def open(self, mode: str, **kwargs: object) -> io.BytesIO:
        if mode == "rb":
            return io.BytesIO(self.bucket.objects[self.name])
        return _FakeWriter(self.bucket.objects, self.name)

    def rewrite(
        self, source: "_FakeBlob", token: str | None = None, if_generation_match: int | None = None
    ) -> tuple[str | None, int, int]:
        data = source.bucket.objects[source.name]
        # Take two calls, as a large object does.
        if token is None:
            return "rewrite-token", 0, len(data)
        self.bucket.objects[self.name] = data
        return None, len(data), len(data)


class _FakeBucket:
    """In-memory stand-in for a Cloud Storage bucket."""

    def __init__(self, name: str):
        self.name = name
        self.objects: dict[str, bytes] = {}

    def blob(self, name: str) -> _FakeBlob:
        return _FakeBlob(self, name)

    def list_blobs(self, prefix: str) -> list[_FakeBlob]:
        return [_FakeBlob(self, name) for name in self.objects if name.startswith(prefix)]


class ChangesExporterTestCase(unittest.TestCase):
    """Tests for ChangesExporter."""

    def test_export(self) -> None:
        """Test that the query names the table, files and start time when a
        table is exported.
        """
        # Fake BigQuery and Cloud Storage clients, and the start of the
        # changes.
        client = MagicMock()
        storage_client = MagicMock()
        storage_client.bucket.side_effect = _FakeBucket
        start_time = datetime(2026, 12, 14, 9, 30, tzinfo=UTC)

        # Export one table's changes.
        ChangesExporter(client, "ppdb-changes-temp", "ppdb-public-exports", "US", storage_client).export(
            "ppdb-dev-5c07.ppdb_promotion.DiaSource", start_time, _SOURCES
        )

        # The SQL names the files and the table's changes.
        sql = client.query.call_args.args[0]
        self.assertIn(f"gs://ppdb-changes-temp/{_SOURCES}*.parquet", sql)
        self.assertIn("CHANGES(TABLE `ppdb-dev-5c07.ppdb_promotion.DiaSource`, @start_time, NULL)", sql)
        self.assertIn("SELECT * EXCEPT (geo_point)", sql)

        # The start time is a query parameter, and the job is waited for.
        parameter = client.query.call_args.kwargs["job_config"].query_parameters[0]
        self.assertEqual(parameter.value, start_time)
        client.query.return_value.result.assert_called_once_with()


class ChangesZipTestCase(unittest.TestCase):
    """Tests for the ZIP file of ChangesExporter."""

    def setUp(self) -> None:
        # Fake temporary and public buckets.
        self.temp = _FakeBucket("ppdb-changes-temp")
        self.public = _FakeBucket("ppdb-public-exports")
        buckets = {bucket.name: bucket for bucket in (self.temp, self.public)}
        storage_client = MagicMock()
        storage_client.bucket.side_effect = buckets.get

        # Exporter for one date's changes, which runs no queries here.
        self.exporter = ChangesExporter(
            MagicMock(), self.temp.name, self.public.name, storage_client=storage_client
        )
        self.date = date(2026, 12, 14)

    def test_published_name(self) -> None:
        """Test that the published name varies only by the date."""
        # The name has no time.
        self.assertEqual(self.exporter.published_name(self.date), _PUBLISHED)

    def test_check_not_published(self) -> None:
        """Test that the check fails when the date's file exists."""
        # Nothing is published yet.
        self.exporter.check_not_published(self.date)

        # The published file is an error.
        self.public.objects[_PUBLISHED] = b""
        with self.assertRaises(ChangesExistError):
            self.exporter.check_not_published(self.date)

    def test_build_and_publish(self) -> None:
        """Test that the published ZIP holds every part of each table when it
        is built and copied.
        """
        # Parts of this run, out of order, and one of an earlier run.
        self.temp.objects = {
            f"{_OBJECTS}000000000000.parquet": b"objects",
            f"{_SOURCES}000000000001.parquet": b"sources 1",
            f"{_SOURCES}000000000000.parquet": b"sources 0",
            f"{_FOLDER}/DiaSource-20261214T080000Z-000000000000.parquet": b"earlier run",
        }

        # Building publishes nothing.
        self.exporter.build_zip([_OBJECTS, _SOURCES], "changes.zip")
        self.assertEqual(self.public.objects, {})

        # Publishing copies the ZIP to the date's name.
        uri = self.exporter.publish("changes.zip", self.date)
        self.assertEqual(uri, f"gs://ppdb-public-exports/{_PUBLISHED}")

        # The ZIP has this run's parts in order, under their file names.
        with zipfile.ZipFile(io.BytesIO(self.public.objects[_PUBLISHED])) as zip_file:
            self.assertEqual(
                zip_file.namelist(),
                [
                    "DiaObject-20261214T093000Z-000000000000.parquet",
                    "DiaSource-20261214T093000Z-000000000000.parquet",
                    "DiaSource-20261214T093000Z-000000000001.parquet",
                ],
            )
            self.assertEqual(zip_file.read("DiaSource-20261214T093000Z-000000000001.parquet"), b"sources 1")

    def test_build_missing_table(self) -> None:
        """Test that no ZIP is created when a table has no files."""
        # Only one table's part.
        self.temp.objects = {f"{_OBJECTS}000000000000.parquet": b"objects"}

        # The other table's absence is an error.
        with self.assertRaisesRegex(RuntimeError, "No Parquet files found"):
            self.exporter.build_zip([_OBJECTS, _SOURCES], "changes.zip")
        self.assertNotIn("changes.zip", self.temp.objects)


if __name__ == "__main__":
    unittest.main()
