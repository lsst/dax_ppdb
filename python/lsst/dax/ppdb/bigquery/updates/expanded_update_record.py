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

__all__ = ["ExpandedUpdateRecord", "RecordId"]

from typing import Any

from pydantic import BaseModel, Field

from lsst.dax.apdb import ApdbTables, ApdbUpdateRecord

type RecordId = dict[str, int | float]
"""Identifier of an updated record, mapping each key column to its value.
Values are int or float, the types that ``ApdbUpdateRecord.record_id()``
allows.
"""


class ExpandedUpdateRecord(BaseModel):
    """A single normalized (expanded) update row.

    This model represents one field-level update after expanding an
    original logical update event into one row per updated field.
    It is the canonical shape loaded into the BigQuery updates table.
    """

    table_name: str = Field(
        ...,
        min_length=1,
        description=("Logical target table for the update (e.g., 'DiaObject', 'DiaSource')."),
    )

    record_id: RecordId = Field(
        ...,
        description=(
            "Identifier of the record being updated, as a mapping from each key column to its value, "
            "in order."
        ),
    )

    field_name: str = Field(
        ...,
        min_length=1,
        description=("Name of the target column being updated."),
    )

    field_value: Any = Field(
        ...,
        description=("New value for the field."),
    )

    apdb_replica_chunk: int = Field(
        ...,
        ge=0,
        description=("Source replica chunk identifier associated with this update."),
    )

    update_time_ns: int = Field(
        ge=0,
        description=("Source event timestamp in nanoseconds since the epoch."),
    )

    update_order: int = Field(
        description=("Ordering value within the replica chunk or update batch."),
    )

    @staticmethod
    def _check_diaobject_validity_start(record_id: RecordId) -> None:
        """Check that a DiaObject record ID has a valid validity start.

        Parameters
        ----------
        record_id
            The record ID of a DiaObject update record.

        Raises
        ------
        ValueError
            Raised if the record ID has no ``validityStartMjdTai``, has the
            value ``-1.0``, or has a value that isn't positive.

        Notes
        -----
        A DiaObject update names the version it applies to by
        ``validityStartMjdTai``. A record without a valid value can't name
        the version, so it is rejected instead of being dropped by the merge
        or applied to the wrong version. A dax_apdb release before DM-57352
        leaves the field out of the record ID. A later release reports
        ``-1.0`` for records from an APDB whose update records weren't
        migrated to include it.
        """
        validity_start = record_id.get("validityStartMjdTai")
        if validity_start is None:
            raise ValueError(
                f"DiaObject update record {record_id} has no validityStartMjdTai; "
                "the dax_apdb release may be too old to include it"
            )
        if validity_start == -1.0:
            raise ValueError(
                f"DiaObject update record {record_id} has validityStartMjdTai -1.0; "
                "the APDB update records may not have been migrated"
            )
        if validity_start <= 0:
            raise ValueError(
                f"DiaObject update record {record_id} has an invalid validityStartMjdTai {validity_start}"
            )

    @classmethod
    def from_update_record(
        cls, update_record: ApdbUpdateRecord, apdb_replica_chunk: int
    ) -> list[ExpandedUpdateRecord]:
        """Expand a single APDB update record into field-level update rows.

        Parameters
        ----------
        update_record
            The APDB update record to expand.
        apdb_replica_chunk
            The replica chunk ID associated with this update record.

        Returns
        -------
        `list` [ `ExpandedUpdateRecord` ]
            One expanded record per field being updated.

        Raises
        ------
        ValueError
            Raised if a DiaObject update record has a missing or invalid
            ``validityStartMjdTai``.

        Notes
        -----
        ``ApdbUpdateRecord.record_id()`` returns the fields that identify the
        updated row as a tuple of ``(name, value)`` pairs, such as
        ``(("diaObjectId", 200001), ("validityStartMjdTai", 59589.0))``. Each
        update record class in dax_apdb defines these fields, and names them
        after the APDB columns. They are converted to a `dict` with the same
        keys and order, which becomes ``record_id``. The merge SQL reads each
        key column from ``record_id`` by these names.
        """
        table_name = update_record.apdb_table.value
        record_id = dict(update_record.record_id())
        if update_record.apdb_table == ApdbTables.DiaObject:
            cls._check_diaobject_validity_start(record_id)
        return [
            cls(
                table_name=table_name,
                record_id=record_id,
                field_name=field_name,
                field_value=field_value,
                apdb_replica_chunk=apdb_replica_chunk,
                update_order=update_record.update_order,
                update_time_ns=update_record.update_time_ns,
            )
            for field_name, field_value in update_record.record_payload()
        ]
