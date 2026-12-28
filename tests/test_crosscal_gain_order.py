import os
import subprocess
import sys

import pytest

from caracal.workers.crosscal_worker import get_caltab_final, get_last_gain

TABLES = ["p_1gc.K0", "p_1gc.G0", "p_1gc.B0", "p_1gc.G1", "p_1gc.K1", "p_1gc.F0"]


@pytest.mark.parametrize(
    "my_term,expected",
    [
        ("dummy", [2, 3, 4, 5]),
        ("K", [2, 3, 5]),
        (["F", "G"], [2, 4]),
    ],
)
def test_last_gain_of_each_type_in_table_order(my_term, expected):
    assert get_last_gain(TABLES, my_term=my_term) == expected


def test_no_gaintables():
    assert get_last_gain([]) == []


def test_final_tables_keep_their_interp_and_field():
    interps = [f"interp{i}" for i in range(4)]
    fields = [f"field{i}" for i in range(4)]
    # the last of G and F is F, so G is left out
    assert get_caltab_final("KGBF", TABLES[:3] + ["p_1gc.F0"], interps, fields, "target") == (
        ["p_1gc.K0", "p_1gc.B0", "p_1gc.F0"],
        ["interp0", "interp2", "interp3"],
        ["field0", "field2", "field3"],
    )


def test_order_does_not_depend_on_hash_seed():
    """String hashing, and with it the order of a set, changes between runs (caracal#1720)"""
    code = f"from caracal.workers.crosscal_worker import get_last_gain; print(get_last_gain({TABLES}))"
    runs = [subprocess.Popen([sys.executable, "-c", code], env={**os.environ, "PYTHONHASHSEED": str(seed)}, stdout=subprocess.PIPE, text=True) for seed in range(4)]
    outputs = [run.communicate()[0].strip().splitlines()[-1] for run in runs]
    assert outputs == ["[2, 3, 4, 5]"] * 4
