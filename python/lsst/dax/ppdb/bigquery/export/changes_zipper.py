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

from __future__ import annotations

__all__ = ["ChangesExistError", "ChangesZipper"]

import shutil
import zipfile
from collections.abc import Sequence
from datetime import date

from google.cloud import storage

# Size of the chunks in which a Parquet file is copied into the ZIP file.
_COPY_BYTES = 8 * 1024 * 1024


class ChangesExistError(RuntimeError):
    """Raised if the ZIP file of a date's changes already exists."""


class ChangesZipper:
    """Builds the ZIP file of a promotion's changes from Parquet files, and
    publishes it.

    Parameters
    ----------
    temp_bucket_name
        Name of the Cloud Storage bucket that holds the Parquet files, in which
        the ZIP file is built.
    public_bucket_name
        Name of the Cloud Storage bucket to which the ZIP file is published.
    client
        Cloud Storage client, or None to create one.
    """

    def __init__(
        self, temp_bucket_name: str, public_bucket_name: str, client: storage.Client | None = None
    ):
        client = client if client is not None else storage.Client()
        self._temp_bucket = client.bucket(temp_bucket_name)
        self._public_bucket = client.bucket(public_bucket_name)

    @staticmethod
    def published_name(changes_date: date) -> str:
        """Return the name of a date's ZIP file in the public bucket.

        Parameters
        ----------
        changes_date
            Date of the changes.

        Returns
        -------
        `str`
            Name of the object.
        """
        return f"changes/ppdb-changes-{changes_date.isoformat()}.zip"

    def check_not_published(self, changes_date: date) -> None:
        """Check that a date's ZIP file hasn't been published.

        Parameters
        ----------
        changes_date
            Date of the changes.

        Raises
        ------
        ChangesExistError
            Raised if the ZIP file exists.
        """
        blob = self._public_bucket.blob(self.published_name(changes_date))
        if blob.exists():
            raise ChangesExistError(
                f"The changes file already exists: gs://{self._public_bucket.name}/{blob.name}"
            )

    def build(self, prefixes: Sequence[str], zip_name: str) -> None:
        """Build a ZIP file in the temporary bucket from Parquet files there.

        Parameters
        ----------
        prefixes
            Start of the names of the Parquet files of each table. Each prefix
            must match at least one file.
        zip_name
            Name of the ZIP file in the temporary bucket.

        Raises
        ------
        RuntimeError
            Raised if a prefix matches no files.

        Notes
        -----
        The files are streamed into the ZIP file without compression, since
        Parquet is already compressed. Each is stored under the last part of
        its name. The ZIP object is only created if the whole file is written.
        """
        parts = []
        for prefix in prefixes:
            blobs = sorted(self._temp_bucket.list_blobs(prefix=prefix), key=lambda blob: blob.name)
            if not blobs:
                raise RuntimeError(f"No Parquet files found: gs://{self._temp_bucket.name}/{prefix}*")
            parts.extend(blobs)

        zip_blob = self._temp_bucket.blob(zip_name)
        with zip_blob.open("wb", content_type="application/zip", ignore_flush=True) as stream:
            # The ZIP file is closed only on success. On an error, the blob
            # writer ends the upload without creating the object.
            zip_file = zipfile.ZipFile(stream, "w", compression=zipfile.ZIP_STORED)
            for part in parts:
                member_name = part.name.rsplit("/", 1)[-1]
                with part.open("rb") as source, zip_file.open(member_name, "w", force_zip64=True) as member:
                    shutil.copyfileobj(source, member, _COPY_BYTES)
            zip_file.close()

    def publish(self, zip_name: str, changes_date: date) -> str:
        """Copy a ZIP file from the temporary bucket to the public bucket.

        Parameters
        ----------
        zip_name
            Name of the ZIP file in the temporary bucket.
        changes_date
            Date of the changes, which names the published file.

        Returns
        -------
        `str`
            URI of the published file.

        Raises
        ------
        google.api_core.exceptions.PreconditionFailed
            Raised if the date's file has already been published.
        """
        source = self._temp_bucket.blob(zip_name)
        destination = self._public_bucket.blob(self.published_name(changes_date))
        # A large object takes several rewrite calls. The generation match
        # means an existing file is never overwritten.
        token, _, _ = destination.rewrite(source, if_generation_match=0)
        while token is not None:
            token, _, _ = destination.rewrite(source, token=token, if_generation_match=0)
        return f"gs://{self._public_bucket.name}/{destination.name}"
