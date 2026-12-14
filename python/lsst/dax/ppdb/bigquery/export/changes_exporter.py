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

__all__ = ["ChangesExporter"]

from datetime import datetime

from google.cloud import bigquery

from ..sql_resource import SqlResource


class ChangesExporter:
    """Exports the changes made to BigQuery tables to Parquet files in Cloud
    Storage, using ``CHANGES()``.

    Parameters
    ----------
    client
        BigQuery client that runs the exports.
    bucket_name
        Name of the Cloud Storage bucket for the Parquet files.
    location
        Location in which the export jobs run.

    Notes
    -----
    Each table must have had ``enable_change_history`` set before the changes
    were made.
    """

    def __init__(self, client: bigquery.Client, bucket_name: str, location: str | None = None):
        self._client = client
        self._bucket_name = bucket_name
        self._location = location

    def export(self, table_fqn: str, start_time: datetime, prefix: str) -> bigquery.QueryJob:
        """Export the changes made to a table since a time.

        Parameters
        ----------
        table_fqn
            Fully qualified name of the table.
        start_time
            Time from which changes are exported.
        prefix
            Start of the names of the Parquet files in the bucket. BigQuery
            appends a part number and ``.parquet``. The prefix must be unique
            to this export, because files that match it are overwritten.

        Returns
        -------
        `google.cloud.bigquery.QueryJob`
            The finished export job.

        Notes
        -----
        A table with no changes still gets one file, with the schema and no
        rows.
        """
        sql = SqlResource(
            "export_changes",
            format_args={"uri": f"gs://{self._bucket_name}/{prefix}*.parquet", "table": table_fqn},
        ).sql
        job_config = bigquery.QueryJobConfig(
            query_parameters=[bigquery.ScalarQueryParameter("start_time", "TIMESTAMP", start_time)]
        )
        job = self._client.query(sql, job_config=job_config, location=self._location)
        job.result()
        return job
