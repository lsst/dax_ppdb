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

import astropy.time

from lsst.dax.apdb import (
    ApdbCloseDiaObjectValidityRecord,
    ApdbReassignDiaSourceToDiaObjectRecord,
    ApdbReassignDiaSourceToSSObjectRecord,
    ApdbUpdateNDiaSourcesRecord,
    ApdbWithdrawDiaForcedSourceRecord,
    ApdbWithdrawDiaSourceRecord,
)
from lsst.dax.ppdb.bigquery.updates import ExpandedUpdateRecord, UpdateRecords
from lsst.dax.ppdb.tests._updates import _create_test_update_records


class ExpandedUpdateRecordTestCase(unittest.TestCase):
    """Test ExpandedUpdateRecord.from_update_record functionality."""

    def setUp(self) -> None:
        """Set up test fixtures."""
        # Define fixed update times.
        self.update_time = astropy.time.Time("2021-03-01T12:00:00", format="isot", scale="tai")
        self.update_time_ns = int(self.update_time.unix_tai * 1e9)

        # Define a dummy replica chunk ID to use in tests.
        self.replica_chunk_id = 12345

    def test_reassign_diasource_to_diaobject(self) -> None:
        """Test from_update_record with
        ApdbReassignDiaSourceToDiaObjectRecord.
        """
        record = ApdbReassignDiaSourceToDiaObjectRecord(
            update_time_ns=self.update_time_ns,
            update_order=0,
            diaSourceId=100001,
            diaObjectId=300001,
            ra=45.0,
            dec=-30.0,
            midpointMjdTai=60000.0,
        )

        expanded = ExpandedUpdateRecord.from_update_record(record, self.replica_chunk_id)

        # Should expand to 1 record (diaObjectId)
        self.assertEqual(len(expanded), 1)

        expanded_record = expanded[0]
        self.assertIsInstance(expanded_record, ExpandedUpdateRecord)
        self.assertEqual(expanded_record.table_name, "DiaSource")
        self.assertEqual(expanded_record.record_id, {"diaSourceId": 100001})
        self.assertEqual(expanded_record.field_name, "diaObjectId")
        self.assertEqual(expanded_record.field_value, 300001)
        self.assertEqual(expanded_record.apdb_replica_chunk, self.replica_chunk_id)
        self.assertEqual(expanded_record.update_order, 0)
        self.assertEqual(expanded_record.update_time_ns, self.update_time_ns)

    def test_reassign_diasource_to_ssobject(self) -> None:
        """Test from_update_record with
        ApdbReassignDiaSourceToSSObjectRecord.
        """
        record = ApdbReassignDiaSourceToSSObjectRecord(
            update_time_ns=self.update_time_ns,
            update_order=0,
            diaSourceId=100001,
            ssObjectId=2001,
            ssObjectReassocTimeMjdTai=float(self.update_time.tai.mjd),
            ra=45.0,
            dec=-30.0,
            midpointMjdTai=60000.0,
        )

        expanded = ExpandedUpdateRecord.from_update_record(record, self.replica_chunk_id)

        # Should expand to 2 records (ssObjectId and ssObjectReassocTimeMjdTai)
        self.assertEqual(len(expanded), 2)

        # Check first expanded record (ssObjectId)
        first_record = expanded[0]
        self.assertIsInstance(first_record, ExpandedUpdateRecord)
        self.assertEqual(first_record.table_name, "DiaSource")
        self.assertEqual(first_record.record_id, {"diaSourceId": 100001})
        self.assertEqual(first_record.field_name, "ssObjectId")
        self.assertEqual(first_record.field_value, 2001)
        self.assertEqual(first_record.apdb_replica_chunk, self.replica_chunk_id)
        self.assertEqual(first_record.update_order, 0)
        self.assertEqual(first_record.update_time_ns, self.update_time_ns)

        # Check second expanded record (ssObjectReassocTimeMjdTai)
        second_record = expanded[1]
        self.assertEqual(second_record.table_name, "DiaSource")
        self.assertEqual(second_record.record_id, {"diaSourceId": 100001})
        self.assertEqual(second_record.field_name, "ssObjectReassocTimeMjdTai")
        self.assertEqual(second_record.field_value, float(self.update_time.tai.mjd))

    def test_withdraw_diasource(self) -> None:
        """Test from_update_record with ApdbWithdrawDiaSourceRecord."""
        record = ApdbWithdrawDiaSourceRecord(
            update_time_ns=self.update_time_ns,
            update_order=2,
            diaSourceId=100003,
            timeWithdrawnMjdTai=self.update_time.tai.mjd,
            ra=45.0,
            dec=-30.0,
            midpointMjdTai=60000.0,
        )

        expanded = ExpandedUpdateRecord.from_update_record(record, self.replica_chunk_id)

        # Should expand to 1 record (timeWithdrawnMjdTai)
        self.assertEqual(len(expanded), 1)

        expanded_record = expanded[0]
        self.assertEqual(expanded_record.table_name, "DiaSource")
        self.assertEqual(expanded_record.record_id, {"diaSourceId": 100003})
        self.assertEqual(expanded_record.field_name, "timeWithdrawnMjdTai")
        self.assertEqual(expanded_record.field_value, self.update_time.tai.mjd)

    def test_update_n_dia_sources(self) -> None:
        """Test from_update_record with ApdbUpdateNDiaSourcesRecord."""
        record = ApdbUpdateNDiaSourcesRecord(
            update_time_ns=self.update_time_ns,
            update_order=5,
            diaObjectId=200002,
            validityStartMjdTai=60000.0,
            nDiaSources=10,
            ra=45.0,
            dec=-30.0,
        )

        expanded = ExpandedUpdateRecord.from_update_record(record, self.replica_chunk_id)

        # Should expand to 1 record (nDiaSources)
        self.assertEqual(len(expanded), 1)

        expanded_record = expanded[0]
        self.assertEqual(expanded_record.table_name, "DiaObject")
        self.assertEqual(expanded_record.record_id, {"diaObjectId": 200002, "validityStartMjdTai": 60000.0})
        self.assertEqual(expanded_record.field_name, "nDiaSources")
        self.assertEqual(expanded_record.field_value, 10)

    def test_close_diaobject_validity(self) -> None:
        """Test from_update_record with ApdbCloseDiaObjectValidityRecord."""
        record = ApdbCloseDiaObjectValidityRecord(
            update_time_ns=self.update_time_ns,
            update_order=4,
            diaObjectId=200001,
            validityStartMjdTai=self.update_time.tai.mjd - 1.0,
            validityEndMjdTai=self.update_time.tai.mjd,
            nDiaSources=5,
            ra=45.0,
            dec=-30.0,
        )

        expanded = ExpandedUpdateRecord.from_update_record(record, self.replica_chunk_id)

        # Should expand to 2 records (validityEndMjdTai and nDiaSources)
        self.assertEqual(len(expanded), 2)

        # Check first expanded record (validityEndMjdTai)
        first_record = expanded[0]
        self.assertIsInstance(first_record, ExpandedUpdateRecord)
        self.assertEqual(first_record.table_name, "DiaObject")
        self.assertEqual(
            first_record.record_id,
            {"diaObjectId": 200001, "validityStartMjdTai": self.update_time.tai.mjd - 1.0},
        )
        self.assertEqual(first_record.field_name, "validityEndMjdTai")
        self.assertEqual(first_record.field_value, self.update_time.tai.mjd)

        # Check second expanded record (nDiaSources)
        second_record = expanded[1]
        self.assertEqual(second_record.table_name, "DiaObject")
        self.assertEqual(
            second_record.record_id,
            {"diaObjectId": 200001, "validityStartMjdTai": self.update_time.tai.mjd - 1.0},
        )
        self.assertEqual(second_record.field_name, "nDiaSources")
        self.assertEqual(second_record.field_value, 5)

    def test_invalid_validity_start(self) -> None:
        """Test that from_update_record raises ValueError when a DiaObject
        update record's validityStartMjdTai is missing, is -1.0 or isn't
        positive.
        """

        def make_record(validity_start: float) -> ApdbUpdateNDiaSourcesRecord:
            # DiaObject update record with the given validity start.
            return ApdbUpdateNDiaSourcesRecord(
                update_time_ns=self.update_time_ns,
                update_order=5,
                diaObjectId=200002,
                validityStartMjdTai=validity_start,
                nDiaSources=10,
                ra=45.0,
                dec=-30.0,
            )

        # Missing: a record with no validity start, as from a dax_apdb release
        # before DM-57352. The current dax_apdb requires the field, so the
        # record is built with a value that is then set to None, ignoring the
        # typing, which disallows this.
        record = make_record(59589.0)
        record.validityStartMjdTai = None
        with self.assertRaisesRegex(ValueError, "has no validityStartMjdTai"):
            ExpandedUpdateRecord.from_update_record(record, self.replica_chunk_id)

        # -1.0: a record read from an APDB that wasn't migrated.
        with self.assertRaisesRegex(ValueError, "may not have been migrated"):
            ExpandedUpdateRecord.from_update_record(make_record(-1.0), self.replica_chunk_id)

        # Not positive: a record with a validity start of 0.0.
        with self.assertRaisesRegex(ValueError, "invalid validityStartMjdTai"):
            ExpandedUpdateRecord.from_update_record(make_record(0.0), self.replica_chunk_id)

    def test_withdraw_diaforcedsource(self) -> None:
        """Test from_update_record with ApdbWithdrawDiaForcedSourceRecord."""
        record = ApdbWithdrawDiaForcedSourceRecord(
            update_time_ns=self.update_time_ns,
            update_order=2,
            diaObjectId=200001,
            visit=12345,
            detector=42,
            timeWithdrawnMjdTai=self.update_time.tai.mjd,
            ra=45.0,
            dec=-30.0,
            midpointMjdTai=60000.0,
        )

        expanded = ExpandedUpdateRecord.from_update_record(record, self.replica_chunk_id)

        # Should expand to 1 record (timeWithdrawnMjdTai)
        self.assertEqual(len(expanded), 1)

        expanded_record = expanded[0]
        self.assertEqual(expanded_record.table_name, "DiaForcedSource")
        # The record ID should be the composite key components
        # (diaObjectId, visit, detector) for BigQuery compatibility.
        expected_record_id = {"diaObjectId": 200001, "visit": 12345, "detector": 42}
        self.assertEqual(expanded_record.record_id, expected_record_id)
        self.assertEqual(expanded_record.field_name, "timeWithdrawnMjdTai")
        self.assertEqual(expanded_record.field_value, self.update_time.tai.mjd)

    def test_update_records_all(self) -> None:
        """Test expanding a full set of update records of multiple types."""
        update_records = _create_test_update_records(self.replica_chunk_id)
        expanded: list[ExpandedUpdateRecord] = []
        for apdb_replica_chunk, record in update_records.records:
            expanded.extend(ExpandedUpdateRecord.from_update_record(record, apdb_replica_chunk))

        self.assertEqual(len(expanded), 10)

        # Verify that all expanded records have the correct apdb_replica_chunk.
        for record in expanded:
            self.assertEqual(record.apdb_replica_chunk, self.replica_chunk_id)

        test_update_time_ns = 1640995200000000000
        test_mjd_tai = 59580.0

        # Verify that the expanded records match the expected order and
        # contents from the input records.
        expected = [
            # From ApdbReassignDiaSourceToDiaObjectRecord (update_order=0)
            ("DiaSource", {"diaSourceId": 100001}, "diaObjectId", 300001, 0, test_update_time_ns),
            # From ApdbReassignDiaSourceToSSObjectRecord (update_order=1)
            ("DiaSource", {"diaSourceId": 100002}, "ssObjectId", 2001, 1, test_update_time_ns),
            (
                "DiaSource",
                {"diaSourceId": 100002},
                "ssObjectReassocTimeMjdTai",
                test_mjd_tai,
                1,
                test_update_time_ns,
            ),
            # From ApdbWithdrawDiaSourceRecord (update_order=2)
            (
                "DiaSource",
                {"diaSourceId": 100003},
                "timeWithdrawnMjdTai",
                test_mjd_tai,
                2,
                test_update_time_ns,
            ),
            # From ApdbWithdrawDiaForcedSourceRecord (update_order=3)
            (
                "DiaForcedSource",
                {"diaObjectId": 200001, "visit": 12345, "detector": 42},
                "timeWithdrawnMjdTai",
                test_mjd_tai,
                3,
                test_update_time_ns,
            ),
            # From ApdbCloseDiaObjectValidityRecord (update_order=4)
            (
                "DiaObject",
                {"diaObjectId": 200001, "validityStartMjdTai": 59589.0},
                "validityEndMjdTai",
                test_mjd_tai,
                4,
                test_update_time_ns,
            ),
            (
                "DiaObject",
                {"diaObjectId": 200001, "validityStartMjdTai": 59589.0},
                "nDiaSources",
                5,
                4,
                test_update_time_ns,
            ),
            # From ApdbUpdateNDiaSourcesRecord (update_order=5)
            (
                "DiaObject",
                {"diaObjectId": 200002, "validityStartMjdTai": 59589.0},
                "nDiaSources",
                10,
                5,
                test_update_time_ns,
            ),
            # From duplicate ApdbReassignDiaSourceToDiaObjectRecord
            (
                "DiaSource",
                {"diaSourceId": 100001},
                "diaObjectId",
                400001,
                0,
                test_update_time_ns + 1000000000,
            ),
            # From duplicate ApdbUpdateNDiaSourcesRecord (earlier timestamp)
            (
                "DiaObject",
                {"diaObjectId": 200002, "validityStartMjdTai": 59589.0},
                "nDiaSources",
                8,
                5,
                test_update_time_ns - 1000000000,
            ),
        ]

        for i, (table_name, record_id, field_name, field_value, update_order, update_time_ns) in enumerate(
            expected
        ):
            with self.subTest(i=i, field_name=field_name):
                self.assertEqual(expanded[i].table_name, table_name)
                self.assertEqual(expanded[i].record_id, record_id)
                self.assertEqual(expanded[i].field_name, field_name)
                self.assertEqual(expanded[i].field_value, field_value)
                self.assertEqual(expanded[i].update_order, update_order)
                self.assertEqual(expanded[i].update_time_ns, update_time_ns)

    def test_empty_records(self) -> None:
        """Test that expanding an empty set of records yields nothing."""
        empty_update_records = UpdateRecords(records=[])
        expanded: list[ExpandedUpdateRecord] = []
        for apdb_replica_chunk, record in empty_update_records.records:
            expanded.extend(ExpandedUpdateRecord.from_update_record(record, apdb_replica_chunk))
        self.assertEqual(len(expanded), 0)


if __name__ == "__main__":
    unittest.main()
