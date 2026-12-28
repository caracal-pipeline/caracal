import os.path
from math import log10

import pytest

import caracal
from caracal import utils
from caracal.workers.polcal_worker import model_stokes_i

# Perley & Butler 2017 (arXiv:1609.05940), Table 5: log10(S/Jy) = sum(a_n * log10(nu/GHz)**n).
# Evaluated here in the paper's own form, so a wrong reffreq, fluxdensity or logarithm base shows up.
PB2017 = {
    "3C138": [1.0088, -0.4981, -0.1552, -0.0102, 0.0223],
    "3C286": [1.2481, -0.4507, -0.1798, 0.0357],
}

# 3C286 in Jy, as tabulated in caracal#1723
FLUX_3C286 = {0.578: 22.117, 0.856: 18.954, 1.284: 15.743, 1.47: 14.717, 1.712: 13.599, 3.0: 9.909}


@pytest.fixture
def models():
    return utils.load_yaml(os.path.join(os.path.dirname(caracal.__file__), "data", "nrao_xcal.yml"))


@pytest.mark.parametrize("freq", [0.35, 0.578, 0.816, 0.856, 1.0, 1.284, 1.47, 1.712, 3.0])
@pytest.mark.parametrize("name", PB2017)
def test_nrao_model_is_perley_butler_2017(models, name, freq):
    expected = 10 ** sum(a * log10(freq) ** n for n, a in enumerate(PB2017[name]))
    assert model_stokes_i(models[name], freq) == pytest.approx(expected, rel=1e-4)


@pytest.mark.parametrize("freq,flux", FLUX_3C286.items())
def test_3c286_flux_density(models, freq, flux):
    assert model_stokes_i(models["3C286"], freq) == pytest.approx(flux, abs=1e-3)
