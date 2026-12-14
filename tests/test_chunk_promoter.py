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

import logging
import unittest
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import MagicMock, patch

import pandas as pd
from google.cloud import bigquery

from lsst.dax.apdb import Apdb, ApdbReplica, ApdbTables
from lsst.dax.ppdb import Ppdb
from lsst.dax.ppdb.bigquery import (
    ChunkPromoter,
    ChunkStatus,
    DatasetType,
    Manifest,
    NoPromotableChunksError,
    PpdbBigQuery,
    PpdbReplicaChunkExtended,
)
from lsst.dax.ppdb.bigquery.chunk_promoter import ChunkPromotionError
from lsst.dax.ppdb.bigquery.ppdb_bigquery import UpdatableField
from lsst.dax.ppdb.bigquery.sql_resource import SqlResource
from lsst.dax.ppdb.bigquery.updates import ExpandedUpdateRecord, UpdateRecords
from lsst.dax.ppdb.gcp import CloudEventLogger
from lsst.dax.ppdb.replicator import Replicator
from lsst.dax.ppdb.tests import (
    PostgresMixin,
    create_bucket,
    create_datasets,
    delete_bucket,
    drop_datasets,
    fill_apdb,
    have_valid_google_credentials,
    make_bigquery_config,
    search_indexes_enabled,
)

_LOG = logging.getLogger(__name__)


@unittest.skipIf(not have_valid_google_credentials(), "Missing valid Google credentials")
class ChunkPromoterTestCase(PostgresMixin, unittest.TestCase):
    """Integration test for the ChunkPromoter promotion workflow.

    Uses fill_apdb + Replicator to generate test data, then loads parquet files
    directly into BigQuery prod and staging tables (simulating chunk
    staging). Only the parquet file containing update records is uploaded to
    GCS, as it is read directly during the promotion process.
    """

    TABLE_NAMES = [
        ApdbTables.DiaObject.value,
        ApdbTables.DiaSource.value,
        ApdbTables.DiaForcedSource.value,
    ]

    def setUp(self):
        """Set up the test case.

        This is complicated because we need to perform all steps of the
        workflow up to promotion, including mock staging. The upload to
        cloud storage is done manually as only the updates file is needed
        for promotion. The table data can be read locally for insertion into
        the staging tables.
        """
        super().setUp()

        # Create APDB and fill with test data including update records.
        apdb_config = self.make_apdb_instance()
        apdb = Apdb.from_config(apdb_config)
        fill_apdb(apdb, include_update_records=True)
        apdb_replica = ApdbReplica.from_config(apdb_config)

        # Create PPDB config with unique BQ dataset and GCS bucket.
        self.bq_client = bigquery.Client()

        self.config = self.make_instance(test_name="test_chunk_promoter")

        # Create the PPDB instance.
        self.ppdb = Ppdb.from_config(self.config)
        assert isinstance(self.ppdb, PpdbBigQuery)

        # Add cleanup of datasets after test.
        self.addCleanup(drop_datasets, self.config)

        # Create the BigQuery datasets for the test.
        create_datasets(self.config)

        # Replicate the APDB data into the PPDB, creating parquet files for
        # each chunk.
        replicator = Replicator(
            apdb_replica,
            self.ppdb,
            update=False,
            min_wait_time=0,
            max_wait_time=0,
            check_interval=0,
        )
        replicator.run(exit_on_empty=True)

        # Create GCS bucket needed for storing parquet with update records.
        self.bucket = create_bucket(self.config)

        # Add cleanup for datasets and bucket after test.
        self.addCleanup(delete_bucket, self.bucket)

        # Set chunk statuses and upload only the updates file to GCS. Table
        # data is loaded from local parquet files directly into BQ, bypassing
        # GCS entirely. We don't use the standard chunk_promoter because we
        # are not attempting to test that functionality here and the parquet
        # files do not need to be uploaded for the test.
        for chunk in self.ppdb.query_chunks():
            chunk_dir = self.ppdb.config.chunk_dir(chunk.id)
            manifest = Manifest.from_json_file(chunk_dir / Manifest.FILE_NAME)
            status = ChunkStatus.SKIPPED if manifest.is_empty_chunk else ChunkStatus.UPLOADED
            gcs_prefix = str(chunk.id)
            gcs_uri = f"gs://{self.config.bucket_name}/{gcs_prefix}"

            update_records_path = chunk_dir / UpdateRecords.PARQUET_FILE_NAME
            if update_records_path.exists():
                blob = self.bucket.blob(f"{gcs_prefix}/{UpdateRecords.PARQUET_FILE_NAME}")
                blob.upload_from_filename(str(update_records_path))

            self.ppdb.update_chunks(
                [chunk.with_new_status(status).with_new_gcs_uri(gcs_uri)],
                fields={UpdatableField.STATUS, UpdatableField.GCS_URI},
            )

    def _load_parquet_to_table(self, parquet_path: Path, table_fqn: str) -> None:
        """Load a local parquet file into a BigQuery table, creating the table
        from the parquet schema if it does not exist.
        """
        with open(parquet_path, "rb") as f:
            job = self.bq_client.load_table_from_file(
                f,
                table_fqn,
                job_config=bigquery.LoadJobConfig(
                    source_format=bigquery.SourceFormat.PARQUET,
                    write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
                ),
            )
            job.result()

    def _create_empty_internal_tables(self, chunk: PpdbReplicaChunkExtended) -> None:
        """Create empty internal tables by loading a chunk's parquet files
        and then truncating them. This gives BigQuery the correct schema.
        """
        for table_name in self.TABLE_NAMES:
            internal_table_fqn = self.config.fqn_for(DatasetType.INTERNAL, table_name)
            parquet_path = self.ppdb.config.chunk_dir(chunk.id) / f"{table_name}.parquet"
            if parquet_path.exists():
                self._load_parquet_to_table(parquet_path, internal_table_fqn)
                self.bq_client.query(f"TRUNCATE TABLE `{internal_table_fqn}`").result()
                # Add the expected geo_point column to the internal table.
                self.bq_client.query(
                    f"ALTER TABLE `{internal_table_fqn}` ADD COLUMN IF NOT EXISTS geo_point GEOGRAPHY"
                ).result()

    def _load_chunk_to_staging(self, chunk: PpdbReplicaChunkExtended) -> None:
        """Load a chunk's parquet files into staging tables and add the
        ``apdb_replica_chunk`` column, simulating the stage_chunk cloud
        function.
        """
        for table_name in self.TABLE_NAMES:
            staging_table_fqn = self.config.fqn_for(DatasetType.STAGING, table_name)
            parquet_path = self.ppdb.config.chunk_dir(chunk.id) / f"{table_name}.parquet"
            if parquet_path.exists():
                self._load_parquet_to_table(parquet_path, staging_table_fqn)
                self.bq_client.query(
                    f"ALTER TABLE `{staging_table_fqn}` ADD COLUMN IF NOT EXISTS apdb_replica_chunk INT64"
                ).result()
                # The stager sets geo_point when it stages a chunk.
                self.bq_client.query(
                    f"ALTER TABLE `{staging_table_fqn}` ADD COLUMN IF NOT EXISTS geo_point GEOGRAPHY"
                ).result()
                self.bq_client.query(
                    f"UPDATE `{staging_table_fqn}` SET apdb_replica_chunk = {chunk.id}, "
                    f"geo_point = ST_GEOGPOINT(`ra`, `dec`) WHERE apdb_replica_chunk IS NULL"
                ).result()

    def _load_updates_to_staging(self) -> None:
        """Load each chunk's updates parquet into the staging ``updates``
        table, simulating the staging of the updates file.
        """
        updates_table_fqn = self.config.fqn_for(DatasetType.STAGING, "updates")
        for chunk in self.ppdb.query_chunks():
            update_path = self.ppdb.config.chunk_dir(chunk.id) / UpdateRecords.PARQUET_FILE_NAME
            if update_path.exists():
                self._load_parquet_to_table(update_path, updates_table_fqn)

    def _query_table(self, table_fqn: str) -> list[dict]:
        """Query all rows from a BQ table."""
        rows = list(self.bq_client.query(f"SELECT * FROM `{table_fqn}`").result())
        return [dict(row) for row in rows]

    def _table_exists(self, table_fqn: str) -> bool:
        """Check if a BQ table exists."""
        try:
            self.bq_client.get_table(table_fqn)
            return True
        except Exception:
            return False

    def _get_expanded_updates(self) -> list[ExpandedUpdateRecord]:
        """Read update records from chunk parquet files and expand them."""
        expanded: list[ExpandedUpdateRecord] = []
        for chunk in self.ppdb.query_chunks():
            update_path = self.ppdb.config.chunk_dir(chunk.id) / UpdateRecords.PARQUET_FILE_NAME
            if update_path.exists():
                update_records = UpdateRecords.from_parquet_file(update_path)
                for apdb_replica_chunk, record in update_records.records:
                    expanded.extend(ExpandedUpdateRecord.from_update_record(record, apdb_replica_chunk))
        return expanded

    def _verify_promoted_data(
        self,
        staging_rows: dict[str, list[dict]],
        expanded_updates: list[ExpandedUpdateRecord],
    ) -> None:
        """Verify promoted data matches staging data with updates applied.

        For each table, builds an expected DataFrame from the staging snapshot
        with update records applied, then compares it against the actual
        internal DataFrame.
        """
        # Keys used by MERGE SQL to match update records to rows.
        merge_match_keys: dict[str, tuple[str, ...]] = {
            "DiaObject": ("diaObjectId",),
            "DiaSource": ("diaSourceId",),
            "DiaForcedSource": ("diaObjectId", "visit", "detector"),
        }

        # Columns that uniquely identify a row for comparison. DiaObject uses
        # a composite key because the same diaObjectId can appear with
        # different validity intervals.
        unique_row_keys = dict(merge_match_keys)
        unique_row_keys["DiaObject"] = ("diaObjectId", "validityStartMjdTai")

        for table_name in self.TABLE_NAMES:
            sort_columns = list(unique_row_keys[table_name])
            match_columns = list(merge_match_keys[table_name])

            # Build expected rows from staging with update records applied.
            expected_rows = []
            for row in staging_rows.get(table_name, []):
                row = dict(row)  # mutable copy
                row.pop("apdb_replica_chunk", None)
                expected_rows.append(row)
            for update in expanded_updates:
                if update.table_name != table_name or update.field_value is None:
                    continue
                for row in expected_rows:
                    if tuple(row[col] for col in match_columns) == update.record_id:
                        row[update.field_name] = update.field_value

            # Convert to DataFrames, sort, and compare.
            expected = pd.DataFrame(expected_rows).sort_values(sort_columns).reset_index(drop=True)
            internal_table_fqn = self.config.fqn_for(DatasetType.INTERNAL, table_name)
            actual = (
                pd.DataFrame(self._query_table(internal_table_fqn))
                .sort_values(sort_columns)
                .reset_index(drop=True)
            )
            actual = actual[expected.columns]
            pd.testing.assert_frame_equal(actual, expected, atol=1e-5)

    def test_promote_chunks(self) -> None:
        """Test that promote_chunks moves staged data into prod, applies
        update records, cleans up tmp tables, marks chunks PROMOTED, and
        recreates the search indexes when they are enabled for tests.
        """
        all_chunks = self.ppdb.query_chunks()
        data_chunks = [c for c in all_chunks if c.status == ChunkStatus.UPLOADED]
        self.assertTrue(data_chunks, "Expected at least one data chunk")

        # Create empty internal tables from parquet data.
        self._create_empty_internal_tables(data_chunks[0])

        # Stage all data chunks, simulating chunk staging.
        for chunk in data_chunks:
            self._load_chunk_to_staging(chunk)
            self.ppdb.update_chunks([chunk.with_new_status(ChunkStatus.STAGED)], fields={"status"})

        # Stage the raw update records into the staging updates table.
        self._load_updates_to_staging()

        # Snapshot the staged rows per table before promotion.
        staging_rows: dict[str, list[dict]] = {}
        for table_name in self.TABLE_NAMES:
            staging_table_fqn = self.config.fqn_for(DatasetType.STAGING, table_name)
            if self._table_exists(staging_table_fqn):
                staging_rows[table_name] = self._query_table(staging_table_fqn)

        # Expand update records before promotion for later verification.
        expanded_updates = self._get_expanded_updates()

        # Promote all chunks, recreating the search indexes only when they
        # are enabled for tests. Publishing is mocked, so the promotion
        # doesn't trigger the exports subscribed to promotion-succeeded.
        chunks_to_promote = self.ppdb.get_promotable_chunks()
        promoter = ChunkPromoter(self.ppdb, CloudEventLogger(_LOG))
        with patch.object(ChunkPromoter, "_publish_success"):
            if search_indexes_enabled():
                promoter.promote_chunks(chunks_to_promote)
            else:
                with patch.object(ChunkPromoter, "_recreate_search_indexes"):
                    promoter.promote_chunks(chunks_to_promote)

        # Verify staging tables are empty.
        for table_name in self.TABLE_NAMES:
            staging_table_fqn = self.config.fqn_for(DatasetType.STAGING, table_name)
            if self._table_exists(staging_table_fqn):
                rows = self._query_table(staging_table_fqn)
                self.assertEqual(len(rows), 0, f"{staging_table_fqn} should be empty")

        # Verify promotion tables were cleaned up.
        for table_name in self.TABLE_NAMES:
            promotion_ref = self.config.fqn_for(DatasetType.PROMOTION, table_name)
            self.assertFalse(self._table_exists(promotion_ref), f"{promotion_ref} should not exist")

        # Verify all chunks are marked PROMOTED.
        for chunk in self.ppdb.query_chunks():
            self.assertEqual(chunk.status, ChunkStatus.PROMOTED, f"Chunk {chunk.id} should be PROMOTED")

        # Verify promoted data matches staging data with updates applied.
        self._verify_promoted_data(staging_rows, expanded_updates)

        # Verify the public DiaObject table contains only the latest version of
        # each DiaObject with the validityEndMjdTai column dropped.
        public_table_fqn = self.config.fqn_for(DatasetType.PUBLIC, ApdbTables.DiaObject.value)
        internal_table_fqn = self.config.fqn_for(DatasetType.INTERNAL, ApdbTables.DiaObject.value)
        self.assertTrue(self._table_exists(public_table_fqn), f"{public_table_fqn} should exist")
        public_field_names = [field.name for field in self.bq_client.get_table(public_table_fqn).schema]
        self.assertNotIn("validityEndMjdTai", public_field_names)
        latest_rows = [
            {name: value for name, value in row.items() if name != "validityEndMjdTai"}
            for row in self._query_table(internal_table_fqn)
            if row["validityEndMjdTai"] is None
        ]
        public_rows = self._query_table(public_table_fqn)
        self.assertEqual(len(public_rows), len(latest_rows))
        self.assertEqual(
            len({row["diaObjectId"] for row in public_rows}),
            len(public_rows),
            "Expected exactly one latest row per diaObjectId in public DiaObject",
        )
        self.assertEqual(
            {row["diaObjectId"] for row in public_rows},
            {row["diaObjectId"] for row in latest_rows},
        )

        expected_public = pd.DataFrame(latest_rows).sort_values("diaObjectId").reset_index(drop=True)
        actual_public = pd.DataFrame(public_rows).sort_values("diaObjectId").reset_index(drop=True)
        actual_public = actual_public[expected_public.columns]
        pd.testing.assert_frame_equal(actual_public, expected_public)

        # Verify no promotable chunks remain after promotion.
        self.assertEqual(self.ppdb.get_promotable_chunks(), [])

        # Verify the diaObjectId search indexes exist on the internal DIA
        # tables and the public DiaObject table, when enabled for tests.
        if search_indexes_enabled():
            expected_indexes = {
                DatasetType.INTERNAL: {
                    (table_name, f"{table_name}_diaObjectId_idx") for table_name in self.TABLE_NAMES
                },
                DatasetType.PUBLIC: {(ApdbTables.DiaObject.value, "DiaObject_diaObjectId_idx")},
            }
            for dataset_type, expected in expected_indexes.items():
                dataset_fqn = self.config.fqn_for(dataset_type)
                rows = self.bq_client.query(
                    f"SELECT table_name, index_name FROM `{dataset_fqn}.INFORMATION_SCHEMA.SEARCH_INDEXES`"
                ).result()
                self.assertEqual({(row.table_name, row.index_name) for row in rows}, expected)

    def test_promote_chunks_empty(self) -> None:
        """Test that promoting an empty list raises NoPromotableChunksError."""
        promoter = ChunkPromoter(self.ppdb, CloudEventLogger(_LOG))
        with self.assertRaises(NoPromotableChunksError):
            promoter.promote_chunks([])


@unittest.skipIf(not have_valid_google_credentials(), "Missing valid Google credentials")
class FillValidityEndTestCase(unittest.TestCase):
    """Test the fill_diaobject_validity_end SQL MERGE logic in isolation.

    Creates minimal BigQuery tables with controlled DiaObject data and
    verifies that validityEndMjdTai is filled correctly across various
    scenarios.
    """

    dataset_types = (DatasetType.PROMOTION, DatasetType.STAGING)

    def setUp(self):
        # Create the PPDB BigQuery config.
        self.config = make_bigquery_config(test_name="test_fill_validity_end")

        # Add cleanup of datasets after test. It is added first, so that any
        # datasets created before a failure are dropped too.
        self.addCleanup(drop_datasets, self.config, self.dataset_types)

        # Create the datasets.
        create_datasets(self.config, self.dataset_types)

        # Build table FQNs for the test tables.
        self.target_table_fqn = self.config.fqn_for(DatasetType.PROMOTION, "DiaObject")
        self.staging_table_fqn = self.config.fqn_for(DatasetType.STAGING, "DiaObject")

        self.bq_client = bigquery.Client()

        # Create target table (promotion DiaObject).
        self.bq_client.query(
            f"""
            CREATE TABLE `{self.target_table_fqn}` (
                diaObjectId INT64,
                validityStartMjdTai FLOAT64,
                validityEndMjdTai FLOAT64
            )
            """
        ).result()

        # Create staging table.
        self.bq_client.query(
            f"""
            CREATE TABLE `{self.staging_table_fqn}` (
                diaObjectId INT64,
                validityStartMjdTai FLOAT64,
                validityEndMjdTai FLOAT64,
                apdb_replica_chunk INT64
            )
            """
        ).result()

    def _insert_target_rows(self, rows: list[tuple]) -> None:
        """Insert rows into the target table.

        Each row is (diaObjectId, validityStartMjdTai, validityEndMjdTai).
        """
        if not rows:
            return
        values = ", ".join(f"({r[0]}, {r[1]}, {'NULL' if r[2] is None else r[2]})" for r in rows)
        self.bq_client.query(
            f"INSERT INTO `{self.target_table_fqn}` (diaObjectId, validityStartMjdTai, validityEndMjdTai) "
            f"VALUES {values}"
        ).result()

    def _insert_staging_rows(self, rows: list[tuple]) -> None:
        """Insert rows into the staging table.

        Each row is (diaObjectId, validityStartMjdTai, validityEndMjdTai,
        apdb_replica_chunk).
        """
        if not rows:
            return
        values = ", ".join(f"({r[0]}, {r[1]}, {'NULL' if r[2] is None else r[2]}, {r[3]})" for r in rows)
        self.bq_client.query(
            f"INSERT INTO `{self.staging_table_fqn}` "
            f"(diaObjectId, validityStartMjdTai, validityEndMjdTai, apdb_replica_chunk) "
            f"VALUES {values}"
        ).result()

    def _run_fill(self) -> None:
        """Execute the fill_diaobject_validity_end SQL."""
        sql = SqlResource(
            "fill_diaobject_validity_end",
            format_args={
                "target_table": self.target_table_fqn,
                "staging_table": self.staging_table_fqn,
            },
        ).sql
        self.bq_client.query(sql).result()

    def _get_target_rows(self) -> list[dict]:
        """Query target table rows sorted by
        (diaObjectId, validityStartMjdTai).
        """
        rows = self.bq_client.query(
            f"SELECT diaObjectId, validityStartMjdTai, validityEndMjdTai "
            f"FROM `{self.target_table_fqn}` ORDER BY diaObjectId, validityStartMjdTai"
        ).result()
        return [dict(row) for row in rows]

    def test_noop_all_end_times_set(self) -> None:
        """No rows are updated when all validityEndMjdTai values are already
        set.
        """
        self._insert_target_rows(
            [
                (1, 1.0, 2.0),
                (1, 2.0, 3.0),
                (1, 3.0, 4.0),
            ]
        )
        self._insert_staging_rows([(1, 3.0, None, 100)])
        self._run_fill()

        rows = self._get_target_rows()
        self.assertEqual(len(rows), 3)
        self.assertEqual(rows[0]["validityEndMjdTai"], 2.0)
        self.assertEqual(rows[1]["validityEndMjdTai"], 3.0)
        self.assertEqual(rows[2]["validityEndMjdTai"], 4.0)

    def test_base_case_fills_chain(self) -> None:
        """NULL validityEndMjdTai values are filled from the next version's
        start time. The last version stays NULL (no successor).
        """
        self._insert_target_rows(
            [
                (1, 1.0, None),
                (1, 2.0, None),
                (1, 3.0, None),
            ]
        )
        self._insert_staging_rows([(1, 3.0, None, 100)])
        self._run_fill()

        rows = self._get_target_rows()
        self.assertEqual(len(rows), 3)
        self.assertEqual(rows[0]["validityEndMjdTai"], 2.0)
        self.assertEqual(rows[1]["validityEndMjdTai"], 3.0)
        self.assertIsNone(rows[2]["validityEndMjdTai"])

    def test_gaps_preserves_existing(self) -> None:
        """Already-set validityEndMjdTai values are preserved even when they
        differ from what LEAD() would compute.
        """
        self._insert_target_rows(
            [
                (1, 1.0, None),
                (1, 2.0, 2.5),  # Explicitly set to 2.5, not 3.0
                (1, 3.0, None),
                (1, 4.0, 4.5),  # Explicitly set to 4.5
            ]
        )
        self._insert_staging_rows([(1, 3.0, None, 100)])
        self._run_fill()

        rows = self._get_target_rows()
        self.assertEqual(len(rows), 4)
        self.assertEqual(rows[0]["validityEndMjdTai"], 2.0)  # Filled: LEAD gives 2.0
        self.assertEqual(rows[1]["validityEndMjdTai"], 2.5)  # Preserved
        self.assertEqual(rows[2]["validityEndMjdTai"], 4.0)  # Filled: LEAD gives 4.0
        self.assertEqual(rows[3]["validityEndMjdTai"], 4.5)  # Preserved

    def test_multiple_objects_independent(self) -> None:
        """Multiple diaObjectIds are filled independently (PARTITION BY)."""
        self._insert_target_rows(
            [
                (1, 1.0, None),
                (1, 2.0, None),
                (2, 10.0, None),
                (2, 20.0, None),
            ]
        )
        self._insert_staging_rows(
            [
                (1, 2.0, None, 100),
                (2, 20.0, None, 100),
            ]
        )
        self._run_fill()

        rows = self._get_target_rows()
        self.assertEqual(len(rows), 4)
        # Object 1
        self.assertEqual(rows[0]["validityEndMjdTai"], 2.0)
        self.assertIsNone(rows[1]["validityEndMjdTai"])
        # Object 2
        self.assertEqual(rows[2]["validityEndMjdTai"], 20.0)
        self.assertIsNone(rows[3]["validityEndMjdTai"])

    def test_staging_filter_only_touches_staged_objects(self) -> None:
        """Only DiaObjects present in the staging table are updated."""
        self._insert_target_rows(
            [
                (1, 1.0, None),
                (1, 2.0, None),
                (2, 10.0, None),
                (2, 20.0, None),
            ]
        )
        # Only object 1 is in staging.
        self._insert_staging_rows([(1, 2.0, None, 100)])
        self._run_fill()

        rows = self._get_target_rows()
        self.assertEqual(len(rows), 4)
        # Object 1: filled
        self.assertEqual(rows[0]["validityEndMjdTai"], 2.0)
        self.assertIsNone(rows[1]["validityEndMjdTai"])
        # Object 2: untouched
        self.assertIsNone(rows[2]["validityEndMjdTai"])
        self.assertIsNone(rows[3]["validityEndMjdTai"])


class ChangesExportPromotionTestCase(unittest.TestCase):
    """Test how promotion runs the changes export, with every GCP service
    mocked.
    """

    MODULE = "lsst.dax.ppdb.bigquery.chunk_promoter"

    def setUp(self) -> None:
        # Recorder of the order of the calls.
        self.calls = MagicMock()

        # Fake GCP clients and collaborators.
        mocks = {}
        for name in ("bigquery", "UpdatesManager", "Publisher", "ChangesExporter"):
            patcher = patch(f"{self.MODULE}.{name}")
            mocks[name] = patcher.start()
            self.addCleanup(patcher.stop)

        # Queries and table copies are recorded.
        client = mocks["bigquery"].Client.return_value
        client.query.side_effect = self._query
        client.copy_table.side_effect = self._copy_table

        # Export steps are recorded too.
        self.exporter = mocks["ChangesExporter"].return_value
        self.calls.attach_mock(self.exporter.check_not_published, "check")
        self.calls.attach_mock(self.exporter.export, "export")
        self.calls.attach_mock(self.exporter.build_zip, "build")
        self.calls.attach_mock(self.exporter.publish, "publish")

        # PPDB with one chunk to promote.
        self.ppdb = MagicMock()
        self.ppdb.config.project_id = "ppdb-dev-5c07"

    def _query(self, sql: str, **kwargs: object) -> MagicMock:
        """Record a query, and return a fake job for it."""
        self.calls.query(sql)
        job = MagicMock(num_dml_affected_rows=0)
        job.result.return_value = [MagicMock(now=datetime(2026, 12, 14, 9, 30, tzinfo=UTC))]
        return job

    def _copy_table(self, *args: object, **kwargs: object) -> MagicMock:
        """Record a table copy, and return a fake job for it."""
        self.calls.copy_table()
        return MagicMock()

    def _promote(self, export: bool = True) -> None:
        """Promote one chunk, with or without the changes buckets."""
        buckets = {}
        if export:
            buckets = {
                "changes_temp_bucket": "ppdb-changes-temp",
                "changes_public_bucket": "ppdb-public-exports",
            }
        promoter = ChunkPromoter(self.ppdb, CloudEventLogger(_LOG), **buckets)
        with (
            patch.object(ChunkPromoter, "_publish_success"),
            patch.object(ChunkPromoter, "_recreate_search_indexes"),
        ):
            promoter.promote_chunks([MagicMock(id=1609459200)])

    def _names(self) -> list[str]:
        """Return the names of the recorded calls, with queries reduced to
        those that matter here.
        """
        names = []
        for name, args, _ in self.calls.mock_calls:
            if name != "query":
                names.append(name)
            elif "enable_change_history" in args[0]:
                names.append("enable")
            elif "INSERT INTO" in args[0]:
                names.append("insert")
            elif "CLUSTER BY geo_point" in args[0]:
                names.append("public")
            elif "DELETE FROM" in args[0]:
                names.append("delete")
        return names

    def test_order(self) -> None:
        """Test that the ZIP is built before the internal tables are replaced
        and published after the public DiaObject table is rebuilt.
        """
        # Promote with the export on.
        self._promote()

        # History is enabled before each insert.
        self.assertEqual(
            self._names(),
            ["check"]
            + ["enable", "insert"] * 3
            + ["export"] * 3
            + ["build"]
            + ["copy_table"] * 3
            + ["public", "publish"]
            + ["delete"] * 4,
        )

    def test_export_off(self) -> None:
        """Test that only a warning is logged when the export is off."""
        # Promote without the buckets.
        with self.assertLogs(_LOG, logging.WARNING):
            self._promote(export=False)

        # No export step runs.
        self.assertEqual(self._names(), ["insert"] * 3 + ["copy_table"] * 3 + ["public"] + ["delete"] * 4)

    def test_file_exists(self) -> None:
        """Test that nothing changes when the date's file exists."""
        # The check finds a published file.
        self.exporter.check_not_published.side_effect = RuntimeError("The changes file already exists")
        with self.assertRaises(ChunkPromotionError):
            self._promote()

        # No table or chunk is changed.
        self.assertEqual(self._names(), ["check"])
        self.ppdb.update_chunks.assert_not_called()

    def test_export_or_build_failure(self) -> None:
        """Test that the internal tables aren't replaced when the export or
        the ZIP fails.
        """
        for method in (self.exporter.export, self.exporter.build_zip):
            with self.subTest(method=method):
                # One step fails.
                self.calls.reset_mock()
                method.side_effect = RuntimeError("403 Access Denied")
                with self.assertRaises(ChunkPromotionError):
                    self._promote()

                # Nothing is replaced or published.
                self.assertNotIn("copy_table", self._names())
                self.assertNotIn("publish", self._names())
                method.side_effect = None

    def test_later_failure(self) -> None:
        """Test that the file stays published when a later step fails."""
        # Marking the chunks promoted fails.
        self.ppdb.update_chunks.side_effect = RuntimeError("could not connect to server")
        with self.assertRaises(ChunkPromotionError):
            self._promote()

        # The file was already published.
        self.assertIn("publish", self._names())

    def test_publish_failure(self) -> None:
        """Test that the promotion succeeds when publishing the file fails."""
        # The copy fails, which is logged as an error.
        self.exporter.publish.side_effect = RuntimeError("503 Service Unavailable")
        with self.assertLogs(_LOG, logging.ERROR):
            self._promote()

        # The chunks are still marked promoted.
        self.ppdb.update_chunks.assert_called_once()


if __name__ == "__main__":
    unittest.main()
