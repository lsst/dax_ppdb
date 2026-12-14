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

from lsst.dax.ppdb.bigquery.export import ChangesExporter, ChangesExistError, ChangesZipper


class _FakeBlob:
    """In-memory stand-in for a Cloud Storage blob."""

    def __init__(self, bucket, name):
        self.bucket = bucket
        self.name = name

    def exists(self):
        return self.name in self.bucket.objects

    def open(self, mode, **kwargs):
        if mode == "rb":
            return io.BytesIO(self.bucket.objects[self.name])
        blob = self

        class _Writer(io.BytesIO):
            def __exit__(self, exc_type, exc_value, traceback):
                if exc_type is None:
                    blob.bucket.objects[blob.name] = self.getvalue()
                return super().__exit__(exc_type, exc_value, traceback)

        return _Writer()

    def rewrite(self, source, token=None, if_generation_match=None):
        data = source.bucket.objects[source.name]
        # Take two calls, as a large object does.
        if token is None:
            return "token", 0, len(data)
        self.bucket.objects[self.name] = data
        return None, len(data), len(data)


class _FakeBucket:
    """In-memory stand-in for a Cloud Storage bucket."""

    def __init__(self, name):
        self.name = name
        self.objects = {}

    def blob(self, name):
        return _FakeBlob(self, name)

    def list_blobs(self, prefix):
        return [_FakeBlob(self, name) for name in self.objects if name.startswith(prefix)]


class ChangesExporterTestCase(unittest.TestCase):
    """Tests for ChangesExporter."""

    def test_export(self) -> None:
        """The export query names the table, the files and the start time."""
        client = MagicMock()
        start_time = datetime(2026, 12, 14, 9, 30, tzinfo=UTC)
        ChangesExporter(client, "temp", "US").export(
            "project.dataset.DiaSource", start_time, "2026-12-14/DiaSource-20261214T093000Z-"
        )

        sql = client.query.call_args.args[0]
        self.assertIn("gs://temp/2026-12-14/DiaSource-20261214T093000Z-*.parquet", sql)
        self.assertIn("CHANGES(TABLE `project.dataset.DiaSource`, @start_time, NULL)", sql)
        self.assertIn("SELECT * EXCEPT (geo_point)", sql)
        parameter = client.query.call_args.kwargs["job_config"].query_parameters[0]
        self.assertEqual(parameter.value, start_time)
        client.query.return_value.result.assert_called_once_with()


class ChangesZipperTestCase(unittest.TestCase):
    """Tests for ChangesZipper."""

    def setUp(self) -> None:
        self.temp = _FakeBucket("temp")
        self.public = _FakeBucket("public")
        client = MagicMock()
        client.bucket.side_effect = {"temp": self.temp, "public": self.public}.__getitem__
        self.zipper = ChangesZipper("temp", "public", client)
        self.date = date(2026, 12, 14)

    def test_published_name(self) -> None:
        """The published name varies only by the date."""
        self.assertEqual(self.zipper.published_name(self.date), "changes/ppdb-changes-2026-12-14.zip")

    def test_check_not_published(self) -> None:
        """An existing file for the date is an error."""
        self.zipper.check_not_published(self.date)
        self.public.objects["changes/ppdb-changes-2026-12-14.zip"] = b""
        with self.assertRaises(ChangesExistError):
            self.zipper.check_not_published(self.date)

    def test_build_and_publish(self) -> None:
        """The ZIP holds every part of each table, and is then copied."""
        self.temp.objects = {
            "2026-12-14/DiaObject-T-000000000000.parquet": b"object",
            "2026-12-14/DiaSource-T-000000000001.parquet": b"source 1",
            "2026-12-14/DiaSource-T-000000000000.parquet": b"source 0",
            "2026-12-14/DiaSource-earlier-000000000000.parquet": b"earlier run",
        }
        self.zipper.build(["2026-12-14/DiaObject-T-", "2026-12-14/DiaSource-T-"], "changes.zip")
        self.assertEqual(self.public.objects, {})

        uri = self.zipper.publish("changes.zip", self.date)
        self.assertEqual(uri, "gs://public/changes/ppdb-changes-2026-12-14.zip")
        data = io.BytesIO(self.public.objects["changes/ppdb-changes-2026-12-14.zip"])
        with zipfile.ZipFile(data) as zip_file:
            self.assertEqual(
                zip_file.namelist(),
                [
                    "DiaObject-T-000000000000.parquet",
                    "DiaSource-T-000000000000.parquet",
                    "DiaSource-T-000000000001.parquet",
                ],
            )
            self.assertEqual(zip_file.read("DiaSource-T-000000000001.parquet"), b"source 1")

    def test_build_missing_table(self) -> None:
        """A table with no files is an error, and no ZIP is created."""
        self.temp.objects = {"2026-12-14/DiaObject-T-000000000000.parquet": b"object"}
        with self.assertRaises(RuntimeError):
            self.zipper.build(["2026-12-14/DiaObject-T-", "2026-12-14/DiaSource-T-"], "changes.zip")
        self.assertNotIn("changes.zip", self.temp.objects)


if __name__ == "__main__":
    unittest.main()
