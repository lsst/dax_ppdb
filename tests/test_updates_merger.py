# This file is part of dax_ppdb.
#
# Developed for the LSST Data Management System.
# This product includes software developed by the LSST Project
# (http://www.lsst.org).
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
# along with this program.  If not, see <http://www.gnu.org/licenses/>.

import unittest

from google.api_core.exceptions import GoogleAPICallError
from google.cloud import bigquery

from lsst.dax.ppdb.bigquery import DatasetType
from lsst.dax.ppdb.bigquery.updates import (
    DiaForcedSourceUpdatesMerger,
    DiaObjectUpdatesMerger,
    DiaSourceUpdatesMerger,
    ExpandedUpdateRecord,
    ExpandedUpdatesTable,
    UpdatesMerger,
)
from lsst.dax.ppdb.tests import (
    create_datasets,
    drop_datasets,
    have_valid_google_credentials,
    json_rows_to_buf,
    make_bigquery_config,
)
from lsst.dax.ppdb.tests._updates import _create_test_update_records


@unittest.skipIf(not have_valid_google_credentials(), "Missing valid Google credentials")
class TestUpdatesMerger(unittest.TestCase):
    """Test UpdatesMerger functionality."""

    dataset_types = (DatasetType.INTERNAL, DatasetType.STAGING, DatasetType.PROMOTION)

    def setUp(self):
        self.client = bigquery.Client()

        self.config = make_bigquery_config("test_updates_merger")

        # Add cleanup for datasets after test.
        self.addCleanup(drop_datasets, self.config, self.dataset_types)

        create_datasets(self.config, self.dataset_types)

    def _build_latest_only(self) -> str:
        """Build the expanded and latest-only updates tables from the test
        update records and return the latest-only table FQN.
        """
        expanded_table = ExpandedUpdatesTable(self.client, self.config)
        expanded_table.create()
        update_records = _create_test_update_records()
        expanded = []
        for apdb_replica_chunk, record in update_records.records:
            expanded.extend(ExpandedUpdateRecord.from_update_record(record, apdb_replica_chunk))
        expanded_table.insert(expanded)
        expanded_table.create_latest_only()
        return expanded_table.latest_only_fqn

    def _create_target_table(self, rows: list[dict] | None = None) -> str:
        """Create the target DiaObject table with the given rows, or with
        rows for the test update records, and return its FQN.
        """
        # DiaObject table with the columns the merge reads and writes.
        schema = [
            bigquery.SchemaField("diaObjectId", "INTEGER", mode="REQUIRED"),
            bigquery.SchemaField("validityStartMjdTai", "FLOAT", mode="REQUIRED"),
            bigquery.SchemaField("validityEndMjdTai", "FLOAT", mode="NULLABLE"),
            bigquery.SchemaField("nDiaSources", "INTEGER", mode="NULLABLE"),
        ]
        table_fqn = self.config.fqn_for(DatasetType.INTERNAL, "DiaObject")
        table = bigquery.Table(table_fqn, schema=schema)
        self.client.create_table(table)

        # Rows for the objects in the test update records, whose DiaObject
        # updates name the version starting at 59589.0.
        if rows is None:
            rows = [
                {
                    "diaObjectId": 200001,
                    "validityStartMjdTai": 59589.0,
                    "validityEndMjdTai": None,
                    "nDiaSources": 3,
                },
                {
                    "diaObjectId": 200002,
                    "validityStartMjdTai": 59589.0,
                    "validityEndMjdTai": None,
                    "nDiaSources": 7,
                },
                {
                    "diaObjectId": 200003,
                    "validityStartMjdTai": 58900.0,
                    "validityEndMjdTai": 59000.0,
                    "nDiaSources": 2,
                },
            ]
        buf = json_rows_to_buf(rows)
        job = self.client.load_table_from_file(
            buf,
            table_fqn,
            job_config=bigquery.LoadJobConfig(source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON),
        )
        job.result()
        return table_fqn

    def _assert_merge_fails(
        self, merger: UpdatesMerger, update: ExpandedUpdateRecord, table_fqn: str, message: str
    ) -> None:
        """Assert that merging the given update into the target table fails
        with the given message and leaves the table unchanged.
        """
        # Latest-only updates table holding only the update.
        expanded_table = ExpandedUpdatesTable(self.client, self.config)
        expanded_table.create()
        expanded_table.insert([update])
        expanded_table.create_latest_only()

        # Target rows before the merge.
        query = f"SELECT * FROM `{table_fqn}`"
        before = sorted(tuple(r.values()) for r in self.client.query(query).result())

        # The merge fails with the message.
        with self.assertRaisesRegex(GoogleAPICallError, message):
            merger.merge(
                client=self.client,
                updates_table_fqn=expanded_table.latest_only_fqn,
                target_dataset_fqn=self.config.fqn_for(DatasetType.INTERNAL),
            )

        # The table is unchanged.
        after = sorted(tuple(r.values()) for r in self.client.query(query).result())
        self.assertEqual(after, before)

    def _create_table(self, table_name: str, schema: list[bigquery.SchemaField], rows: list[dict]) -> str:
        """Create a target table in the internal dataset with the given rows,
        and return its FQN.
        """
        table_fqn = self.config.fqn_for(DatasetType.INTERNAL, table_name)
        self.client.create_table(bigquery.Table(table_fqn, schema=schema))
        job = self.client.load_table_from_file(
            json_rows_to_buf(rows),
            table_fqn,
            job_config=bigquery.LoadJobConfig(source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON),
        )
        job.result()
        return table_fqn

    def test_merge_diaobject(self):
        self._create_target_table()
        latest_only_fqn = self._build_latest_only()
        table_fqn = self.config.fqn_for(DatasetType.INTERNAL, "DiaObject")
        query = f"SELECT * FROM `{table_fqn}` ORDER BY diaObjectId"
        before = {r.diaObjectId: r for r in self.client.query(query).result()}
        merger = DiaObjectUpdatesMerger()
        merger.merge(
            client=self.client,
            updates_table_fqn=latest_only_fqn,
            target_dataset_fqn=self.config.fqn_for(DatasetType.INTERNAL),
        )
        after = {r.diaObjectId: r for r in self.client.query(query).result()}
        self.assertEqual(after[200001].validityEndMjdTai, 59580.0)
        self.assertEqual(after[200001].nDiaSources, 5)
        self.assertIsNone(after[200002].validityEndMjdTai)
        self.assertEqual(after[200002].nDiaSources, 10)
        self.assertEqual(after[200003].validityEndMjdTai, before[200003].validityEndMjdTai)
        self.assertEqual(after[200003].nDiaSources, before[200003].nDiaSources)

    def test_merge_diaobject_multiple_versions(self):
        """Test that updates for two earlier versions of one DiaObject in one
        batch are each applied to their own version, and the latest version
        is unchanged, when the object ID and validity starts use the full
        precision of their types.
        """
        # Three versions of one DiaObject.
        dia_object_id = 170046111606636683
        rows = [
            {
                "diaObjectId": dia_object_id,
                "validityStartMjdTai": 61100.10133101852,
                "validityEndMjdTai": 61101.21712962963,
                "nDiaSources": 1,
            },
            {
                "diaObjectId": dia_object_id,
                "validityStartMjdTai": 61101.21712962963,
                "validityEndMjdTai": 61102.3378125,
                "nDiaSources": 1,
            },
            {
                "diaObjectId": dia_object_id,
                "validityStartMjdTai": 61102.3378125,
                "validityEndMjdTai": None,
                "nDiaSources": 1,
            },
        ]
        table_fqn = self._create_target_table(rows)

        # Updates of nDiaSources for the first two versions.
        expanded_table = ExpandedUpdatesTable(self.client, self.config)
        expanded_table.create()
        expanded_table.insert(
            [
                ExpandedUpdateRecord(
                    table_name="DiaObject",
                    record_id={"diaObjectId": dia_object_id, "validityStartMjdTai": validity_start},
                    field_name="nDiaSources",
                    field_value=n_dia_sources,
                    apdb_replica_chunk=1764633600,
                    update_time_ns=1764633600000000000,
                    update_order=order,
                )
                for order, (validity_start, n_dia_sources) in enumerate(
                    ((61100.10133101852, 2), (61101.21712962963, 3))
                )
            ]
        )
        expanded_table.create_latest_only()

        # Merge of the updates.
        merger = DiaObjectUpdatesMerger()
        merger.merge(
            client=self.client,
            updates_table_fqn=expanded_table.latest_only_fqn,
            target_dataset_fqn=self.config.fqn_for(DatasetType.INTERNAL),
        )
        query = f"SELECT validityStartMjdTai, nDiaSources FROM `{table_fqn}`"
        after = {r.validityStartMjdTai: r.nDiaSources for r in self.client.query(query).result()}

        # Each updated version has its own count, and the latest version is
        # unchanged.
        self.assertEqual(after, {61100.10133101852: 2, 61101.21712962963: 3, 61102.3378125: 1})

    def test_merge_diaobject_unmatched(self):
        """Test that the DiaObject merge fails without changing the table
        when an update names a version that isn't in the table.
        """
        # Target table, which has 200001 only at 59589.0.
        table_fqn = self._create_target_table()

        # An update for 200001 at a validity start that isn't in the table
        # fails with a message naming its key.
        update = ExpandedUpdateRecord(
            table_name="DiaObject",
            record_id={"diaObjectId": 200001, "validityStartMjdTai": 59500.0},
            field_name="nDiaSources",
            field_value=4,
            apdb_replica_chunk=1764633600,
            update_time_ns=1764633600000000000,
            update_order=0,
        )
        self._assert_merge_fails(
            DiaObjectUpdatesMerger(),
            update,
            table_fqn,
            "DiaObject update matches no row: diaObjectId=200001",
        )

    def test_merge_diasource_unmatched(self):
        """Test that the DiaSource merge fails without changing the table
        when an update names a DiaSource that isn't in the table.
        """
        # Target table with one DiaSource.
        schema = [
            bigquery.SchemaField("diaSourceId", "INTEGER", mode="REQUIRED"),
            bigquery.SchemaField("diaObjectId", "INTEGER", mode="NULLABLE"),
            bigquery.SchemaField("ssObjectId", "INTEGER", mode="NULLABLE"),
            bigquery.SchemaField("ssObjectReassocTimeMjdTai", "FLOAT", mode="NULLABLE"),
            bigquery.SchemaField("timeWithdrawnMjdTai", "FLOAT", mode="NULLABLE"),
        ]
        table_fqn = self._create_table(
            "DiaSource",
            schema,
            [
                {
                    "diaSourceId": 100001,
                    "diaObjectId": 200001,
                    "ssObjectId": None,
                    "ssObjectReassocTimeMjdTai": None,
                    "timeWithdrawnMjdTai": None,
                }
            ],
        )

        # An update for a DiaSource that isn't in the table fails with a
        # message naming its key.
        update = ExpandedUpdateRecord(
            table_name="DiaSource",
            record_id={"diaSourceId": 100005},
            field_name="timeWithdrawnMjdTai",
            field_value=59580.0,
            apdb_replica_chunk=1764633600,
            update_time_ns=1764633600000000000,
            update_order=0,
        )
        self._assert_merge_fails(
            DiaSourceUpdatesMerger(),
            update,
            table_fqn,
            "DiaSource update matches no row: diaSourceId=100005",
        )

    def test_merge_diaforcedsource_unmatched(self):
        """Test that the DiaForcedSource merge fails without changing the
        table when an update names a forced source that isn't in the table.
        """
        # Target table with one forced source.
        schema = [
            bigquery.SchemaField("diaObjectId", "INTEGER", mode="REQUIRED"),
            bigquery.SchemaField("visit", "INTEGER", mode="REQUIRED"),
            bigquery.SchemaField("detector", "INTEGER", mode="REQUIRED"),
            bigquery.SchemaField("timeWithdrawnMjdTai", "FLOAT", mode="NULLABLE"),
        ]
        table_fqn = self._create_table(
            "DiaForcedSource",
            schema,
            [{"diaObjectId": 200001, "visit": 12345, "detector": 42, "timeWithdrawnMjdTai": None}],
        )

        # An update for a visit of 200001 that isn't in the table fails with
        # a message naming its key.
        update = ExpandedUpdateRecord(
            table_name="DiaForcedSource",
            record_id={"diaObjectId": 200001, "visit": 12347, "detector": 42},
            field_name="timeWithdrawnMjdTai",
            field_value=59580.0,
            apdb_replica_chunk=1764633600,
            update_time_ns=1764633600000000000,
            update_order=0,
        )
        self._assert_merge_fails(
            DiaForcedSourceUpdatesMerger(),
            update,
            table_fqn,
            "DiaForcedSource update matches no row: diaObjectId=200001, visit=12347, detector=42",
        )

    def test_merge_diasource(self):
        schema = [
            bigquery.SchemaField("diaSourceId", "INTEGER", mode="REQUIRED"),
            bigquery.SchemaField("diaObjectId", "INTEGER", mode="NULLABLE"),
            bigquery.SchemaField("ssObjectId", "INTEGER", mode="NULLABLE"),
            bigquery.SchemaField("ssObjectReassocTimeMjdTai", "FLOAT", mode="NULLABLE"),
            bigquery.SchemaField("timeWithdrawnMjdTai", "FLOAT", mode="NULLABLE"),
        ]
        table_fqn = self.config.fqn_for(DatasetType.INTERNAL, "DiaSource")
        table = bigquery.Table(table_fqn, schema=schema)
        self.client.create_table(table)
        rows = [
            {
                "diaSourceId": 100001,
                "diaObjectId": 200001,
                "ssObjectId": None,
                "ssObjectReassocTimeMjdTai": None,
                "timeWithdrawnMjdTai": None,
            },
            {
                "diaSourceId": 100002,
                "diaObjectId": 200002,
                "ssObjectId": None,
                "ssObjectReassocTimeMjdTai": None,
                "timeWithdrawnMjdTai": None,
            },
            {
                "diaSourceId": 100003,
                "diaObjectId": 200003,
                "ssObjectId": None,
                "ssObjectReassocTimeMjdTai": None,
                "timeWithdrawnMjdTai": None,
            },
            {
                "diaSourceId": 100004,
                "diaObjectId": 200004,
                "ssObjectId": None,
                "ssObjectReassocTimeMjdTai": None,
                "timeWithdrawnMjdTai": None,
            },
        ]
        job = self.client.load_table_from_file(
            json_rows_to_buf(rows),
            table_fqn,
            job_config=bigquery.LoadJobConfig(source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON),
        )
        job.result()

        latest_only_fqn = self._build_latest_only()

        query = f"SELECT * FROM `{table_fqn}` ORDER BY diaSourceId"
        before = {r.diaSourceId: r for r in self.client.query(query).result()}
        merger = DiaSourceUpdatesMerger()
        merger.merge(
            client=self.client,
            updates_table_fqn=latest_only_fqn,
            target_dataset_fqn=self.config.fqn_for(DatasetType.INTERNAL),
        )
        after = {r.diaSourceId: r for r in self.client.query(query).result()}

        self.assertEqual(after[100001].diaObjectId, 400001)
        self.assertEqual(after[100002].ssObjectId, 2001)
        self.assertEqual(after[100002].ssObjectReassocTimeMjdTai, 59580.0)
        self.assertEqual(after[100003].timeWithdrawnMjdTai, 59580.0)
        self.assertEqual(after[100004].diaObjectId, before[100004].diaObjectId)
        self.assertEqual(after[100004].ssObjectId, before[100004].ssObjectId)
        self.assertEqual(after[100004].timeWithdrawnMjdTai, before[100004].timeWithdrawnMjdTai)

    def test_merge_diaforcedsource(self):
        schema = [
            bigquery.SchemaField("diaObjectId", "INTEGER", mode="REQUIRED"),
            bigquery.SchemaField("visit", "INTEGER", mode="REQUIRED"),
            bigquery.SchemaField("detector", "INTEGER", mode="REQUIRED"),
            bigquery.SchemaField("timeWithdrawnMjdTai", "FLOAT", mode="NULLABLE"),
        ]
        table_fqn = self.config.fqn_for(DatasetType.INTERNAL, "DiaForcedSource")
        table = bigquery.Table(table_fqn, schema=schema)
        self.client.create_table(table)
        rows = [
            {"diaObjectId": 200001, "visit": 12345, "detector": 42, "timeWithdrawnMjdTai": None},
            {"diaObjectId": 200001, "visit": 12346, "detector": 42, "timeWithdrawnMjdTai": None},
        ]
        job = self.client.load_table_from_file(
            json_rows_to_buf(rows),
            table_fqn,
            job_config=bigquery.LoadJobConfig(source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON),
        )
        job.result()

        latest_only_fqn = self._build_latest_only()

        query = f"SELECT * FROM `{table_fqn}` ORDER BY diaObjectId, visit, detector"
        before = {(r.diaObjectId, r.visit, r.detector): r for r in self.client.query(query).result()}
        merger = DiaForcedSourceUpdatesMerger()
        merger.merge(
            client=self.client,
            updates_table_fqn=latest_only_fqn,
            target_dataset_fqn=self.config.fqn_for(DatasetType.INTERNAL),
        )
        after = {(r.diaObjectId, r.visit, r.detector): r for r in self.client.query(query).result()}

        self.assertEqual(after[(200001, 12345, 42)].timeWithdrawnMjdTai, 59580.0)
        self.assertEqual(
            after[(200001, 12346, 42)].timeWithdrawnMjdTai,
            before[(200001, 12346, 42)].timeWithdrawnMjdTai,
        )

    def test_merge_no_updates(self):
        self._create_target_table()
        expanded_table = ExpandedUpdatesTable(self.client, self.config)
        expanded_table.create()
        expanded_table.create_latest_only()
        table_fqn = self.config.fqn_for(DatasetType.INTERNAL, "DiaObject")
        before = {r.diaObjectId: r for r in self.client.query(f"SELECT * FROM `{table_fqn}`").result()}
        merger = DiaObjectUpdatesMerger()
        merger.merge(
            client=self.client,
            updates_table_fqn=expanded_table.latest_only_fqn,
            target_dataset_fqn=self.config.fqn_for(DatasetType.INTERNAL),
        )
        after = {r.diaObjectId: r for r in self.client.query(f"SELECT * FROM `{table_fqn}`").result()}
        for obj_id in before:
            self.assertEqual(before[obj_id].validityEndMjdTai, after[obj_id].validityEndMjdTai)
            self.assertEqual(before[obj_id].nDiaSources, after[obj_id].nDiaSources)


if __name__ == "__main__":
    unittest.main()
