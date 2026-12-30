import logging

import numpy as np
import pytest
from casacore.tables import makearrcoldesc, makescacoldesc, maketabdesc, table

import caracal
from caracal.workers.crosscal_worker import report_lost_antennas

NAMES = ["m000", "m001", "m002", "m003"]


@pytest.fixture
def make_caltable(tmp_path):
    def make(flagged, fields=(0,)):
        """A gain table with two time intervals; `flagged` holds (field, antenna, interval) of the failed solutions"""
        rows = [(field, antenna, interval) for field in fields for interval in range(2) for antenna in range(len(NAMES))]
        path = str(tmp_path / "test_primary.K1")
        columns = [makescacoldesc("FIELD_ID", 0), makescacoldesc("ANTENNA1", 0), makearrcoldesc("FLAG", False)]
        with table(path, maketabdesc(columns), nrow=len(rows), ack=False) as tab:
            tab.putcol("FIELD_ID", np.array([row[0] for row in rows]))
            tab.putcol("ANTENNA1", np.array([row[1] for row in rows]))
            tab.putcol("FLAG", np.array([np.full((1, 2), row in flagged) for row in rows]))
        for subtable, names in ("ANTENNA", NAMES), ("FIELD", ["J1939-6342", "J0408-6545"]):
            with table(f"{path}/{subtable}", maketabdesc(makescacoldesc("NAME", "")), nrow=len(names), ack=False) as tab:
                tab.putcol("NAME", names)
            with table(path, readonly=False, ack=False) as tab, table(f"{path}/{subtable}", ack=False) as sub:
                tab.putkeyword(subtable, sub)
        return path

    return make


@pytest.fixture
def records():
    """Log records of CARACal's own logger, which does not have to propagate to the root logger"""
    seen = []
    handler = logging.Handler()
    handler.emit = seen.append
    caracal.log.addHandler(handler)
    yield seen
    caracal.log.removeHandler(handler)


def test_silent_when_every_antenna_is_solved(make_caltable, records):
    # m001 fails in one of its two intervals only
    report_lost_antennas(make_caltable({(0, 1, 0)}))
    assert not records


def test_warns_about_a_lost_antenna(make_caltable, records):
    report_lost_antennas(make_caltable({(0, 1, 0), (0, 1, 1)}))
    assert [record.levelno for record in records] == [logging.WARNING]
    message = records[0].getMessage()
    assert "test_primary.K1: 1 of 4 antennas" in message
    assert "J1939-6342" in message
    assert "m001" in message
    assert "m002" not in message


def test_error_when_half_of_the_antennas_are_lost(make_caltable, records):
    report_lost_antennas(make_caltable({(0, antenna, interval) for antenna in (1, 2) for interval in range(2)}))
    assert [record.levelno for record in records] == [logging.ERROR]
    assert "m001, m002" in records[0].getMessage()


def test_fields_are_checked_separately(make_caltable, records):
    report_lost_antennas(make_caltable({(1, 3, 0), (1, 3, 1)}, fields=(0, 1)))
    assert len(records) == 1
    assert "field J0408-6545" in records[0].getMessage()


def test_missing_table_is_logged(tmp_path, records):
    report_lost_antennas(str(tmp_path / "test_primary.G1"))
    assert [record.levelno for record in records] == [logging.ERROR]
