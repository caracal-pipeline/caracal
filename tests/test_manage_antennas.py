from unittest.mock import Mock

import pytest

from caracal.workers import crosscal_worker
from caracal.workers.utils import manage_antennas


@pytest.fixture
def core_array(monkeypatch):
    antennas = {
        str(i): {"name": name, "frac": fraction, "position": [40 * i, 0, 0], "array_centre_dist": 200}
        for i, (name, fraction) in enumerate([("A", 0.9), ("B", 0.2), ("C", 0.3), ("D", 0.1)])
    }
    monkeypatch.setattr(manage_antennas, "get_antenna_data", lambda *_: {"Flag stats": [None, {"antennas": antennas}]})


def test_refant_prefers_least_flagged_antennas(core_array):
    assert manage_antennas.get_refant(Mock(), Mock(), "test", "test.ms", [], 40, 200, 0) == "D,B,C"


def test_crosscal_rejects_empty_auto_refant(core_array):
    pipeline = Mock(fcal=[["cal"]], refant=["auto"], minbase=[150], maxdist=[1000])
    msinfo = {"FIELD": {"NAME": ["cal"]}}
    config = {"primary": {"order": "K", "solint": ["inf"], "combine": [""], "spw_k": "", "scanselection": "", "reuse_existing_gains": False, "plotgains": False}}

    with pytest.raises(RuntimeError, match="minbase=150.*maxdist=1000.*refant"):
        crosscal_worker.solve("test.ms", msinfo, Mock(), config, pipeline, 0, "test", "cal", "primary")
