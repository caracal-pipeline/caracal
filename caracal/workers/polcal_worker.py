import json
import os
import pickle
import shutil

import numpy
import yaml

import caracal
from caracal.dispatch_crew import utils
from caracal.workers.utils import callibs
from caracal.workers.utils import manage_antennas as manants
from caracal.workers.utils import manage_flagsets as manflags

NAME = "Polarization calibration"
LABEL = "polcal"


def get_dir_path(string, pipeline):
    return string.split(pipeline.output)[1][1:]


def exists(outdir, path):
    _path = os.path.join(outdir, path)
    return os.path.exists(_path)


def scan_length(msinfo, field):
    idx = utils.get_field_id(msinfo, field)[0]
    return float(utils.field_observation_length(msinfo, field)) / len(msinfo["SCAN"][str(idx)])


def model_stokes_i(model, freq):
    """
    Stokes I (Jy) at `freq` (GHz) of a calibrator model, computed the way CASA setjy does with standard="manual":
    S = fluxdensity * x ** (spix[0] + spix[1] * log10(x) + spix[2] * log10(x)**2 + ...), where x = freq / reffreq
    """
    normfreq = freq / float(model["reffreq"][:-3])
    index = sum(spix * numpy.log10(normfreq) ** n for n, spix in enumerate(model["spix"]))
    return model["fluxdensity"][0] * normfreq**index


def xcal_model_fcal_leak(
    msname,
    msinfo,
    prefix_msbase,
    recipe,
    config,
    pipeline,
    i,
    prefix,
    ref,
    polarized_calibrators,
    caltablelist,
    gainfieldlist,
    interplist,
    calwtlist,
    applylist,
    leak_caltablelist,
    leak_gainfieldlist,
    leak_interplist,
    leak_calwtlist,
    leak_applylist,
):
    field = ",".join(getattr(pipeline, config["pol_calib"])[i])
    leak_field = ",".join(getattr(pipeline, config["leakage_calib"])[i])

    freqsel = config.get("freqsel")
    gain_solint = config.get("gain_solint")
    time_solint = config.get("time_solint")

    gaintables = [prefix + ".Gpol1", prefix + ".Kcrs", prefix + ".Xf", prefix + ".Df"]
    interps = ["linear", "nearest", "nearest", "nearest"]
    fields = [field, "", "", ""]
    calwts = [True, False, False, False]
    applyfields = [field, "", "", ""]
    gfields = [field, field, field, leak_field]
    terms = ["G", "KCROSS", "Xf", "Df"]

    if freqsel != "":
        gaintables = [
            prefix + ".Gpol1",
            prefix + ".Kcrs",
            prefix + ".Xref",
            prefix + ".Xf",
            prefix + ".Dref",
            prefix + ".Df",
        ]
        interps = ["linear", "nearest", "nearest", "nearest", "nearest", "nearest"]
        fields = [field, "", "", "", "", ""]
        calwts = [True, False, False, False, False, False]
        applyfields = [field, "", "", "", "", ""]
        gfields = [field, field, field, field, leak_field, leak_field]
        terms = ["G", "KCROSS", "Xref", "Xf", "Dref", "Df"]

    docal = config["reuse_existing_tables"]
    if docal:
        for cal in gaintables:
            if not os.path.exists(os.path.join(pipeline.caltables, cal)):
                caracal.log.info("No polcal table found in %s" % str(os.path.join(pipeline.caltables, cal)))  # noqa: UP031
                docal = False

    if not docal:
        if pipeline.enable_task(config, "set_model_leakage"):
            if config["set_model_leakage"]["unity"]:
                opts = {
                    "vis": msname,
                    "field": leak_field,
                    "standard": "manual",
                    "scalebychan": True,
                    "usescratch": True,
                }
            else:
                modelsky = utils.find_in_native_calibrators(msinfo, leak_field, mode="sky")
                modelpoint = utils.find_in_native_calibrators(msinfo, leak_field, mode="mod")
                standard = utils.find_in_casa_calibrators(msinfo, leak_field)
                if config["set_model_leakage"]["meerkat_skymodel"] and modelsky:
                    # use local sky model of calibrator field if exists
                    opts = {
                        "skymodel": modelsky,
                        "msname": msname,
                        "field-id": utils.get_field_id(msinfo, leak_field)[0],
                        "threads": config["set_model_leakage"]["threads"],
                        "mode": "simulate",
                        "tile-size": config["set_model_leakage"]["tile_size"],
                        "column": "MODEL_DATA",
                    }
                elif modelpoint:  # spectral model if specified in our standard
                    opts = {
                        "vis": msname,
                        "field": leak_field,
                        "standard": "manual",
                        "fluxdensity": modelpoint["I"],
                        "reffreq": "{0:f}GHz".format(modelpoint["ref"] / 1e9),  # noqa: UP030
                        "spix": [modelpoint[a] for a in "abcd"],
                        "scalebychan": True,
                        "usescratch": True,
                    }
                elif standard:  # NRAO model otherwise
                    opts = {
                        "vis": msname,
                        "field": leak_field,
                        "standard": standard,
                        "usescratch": True,
                        "scalebychan": True,
                    }
                else:
                    raise RuntimeError(f'The flux calibrator field "{leak_field}" could not be found in our database or in the CASA NRAO database')
            step = f"set_model_cal-{i:d}"
            cabtouse = "cab/casa_setjy"
            recipe.add(
                cabtouse if "skymodel" not in opts else "cab/simulator",
                step,
                opts,
                input=pipeline.input,
                output=pipeline.output,
                label=f"{step:s}:: Set jansky ms={msname:s}",
            )

        recipe.add(
            "cab/casa_setjy",
            "set_model_%d" % 0,  # noqa: UP031
            {
                "msname": msname,
                "usescratch": True,
                "field": field,
                "standard": "manual",
                "fluxdensity": polarized_calibrators[field]["fluxdensity"],
                "spix": polarized_calibrators[field]["spix"],
                "reffreq": polarized_calibrators[field]["reffreq"],
                "polindex": polarized_calibrators[field]["polindex"],
                "polangle": polarized_calibrators[field]["polangle"],
                "rotmeas": polarized_calibrators[field]["rotmeas"],
            },
            input=pipeline.input,
            output=pipeline.output,
            label="set_model_%d" % 0,  # noqa: UP031
        )

        gain_opts = {
            "vis": msname,
            "caltable": prefix + ".Gpol1:output",
            "field": field,
            "uvrange": config["uvrange"],
            "refant": ref,
            "solint": gain_solint,
            "combine": "",
            "parang": True,
            "gaintype": "G",
            "calmode": "p",
            "spw": "",
        }
        if caltablelist:
            gain_opts.update({
                "gaintable": ["%s:output" % ct for ct in caltablelist],  # noqa: UP031
                "gainfield": gainfieldlist,
                "interp": interplist,
            })

        # Phaseup diagonal of crosshand cal if available
        recipe.add(
            "cab/casa_gaincal",
            "gain_xcal",
            gain_opts,
            input=pipeline.input,
            output=pipeline.caltables,
            label="gain_xcal",
        )

        tmp_gtab = caltablelist + [prefix + ".Gpol1"]
        tmp_field = gainfieldlist + [""]
        tmp_interp = interplist + ["linear"]
        recipe.add(
            "cab/casa_gaincal",
            "crosshand_delay",
            {
                "vis": msname,
                "caltable": prefix + ".Kcrs:output",
                "field": field,
                "uvrange": config["uvrange"],
                "refant": ref,
                "solint": time_solint,
                "combine": "",
                "parang": True,
                "gaintype": "KCROSS",
                "spw": "",
                "gaintable": ["%s:output" % ct for ct in tmp_gtab],  # noqa: UP031
                "gainfield": tmp_field,
                "interp": tmp_interp,
            },
            input=pipeline.input,
            output=pipeline.caltables,
            label="crosshand_delay",
        )

        # Solve for the absolute angle (phase) between the feeds
        # Solve first in a subband free of RFIs and then over the whole bw
        tmp_gtab = caltablelist + [prefix + ".Gpol1", prefix + ".Kcrs"]
        tmp_field = gainfieldlist + ["", ""]
        tmp_interp = interplist + ["linear", "nearest"]
        if freqsel != "":
            recipe.add(
                "cab/casa_polcal",
                "crosshand_phase_ref",
                {
                    "vis": msname,
                    "caltable": prefix + ".Xref:output",
                    "field": field,
                    "uvrange": config["uvrange"],
                    "solint": time_solint,
                    "combine": "",
                    "poltype": "Xf",
                    "refant": ref,
                    "spw": freqsel,
                    "gaintable": ["%s:output" % ct for ct in tmp_gtab],  # noqa: UP031
                    "gainfield": tmp_field,
                    "interp": tmp_interp,
                },
                input=pipeline.input,
                output=pipeline.caltables,
                label="crosshand_phase_ref",
            )
            tmp_gtab = caltablelist + [prefix + ".Gpol1", prefix + ".Kcrs", prefix + ".Xref"]
            tmp_field = gainfieldlist + ["", "", ""]
            tmp_interp = interplist + ["linear", "nearest", "nearest"]
        recipe.add(
            "cab/casa_polcal",
            "crosshand_phase_freq",
            {
                "vis": msname,
                "caltable": prefix + ".Xf:output",
                "field": field,
                "uvrange": config["uvrange"],
                "solint": time_solint,
                "combine": "scan",
                "poltype": "Xf",
                "refant": ref,
                "gaintable": ["%s:output" % ct for ct in tmp_gtab],  # noqa: UP031
                "gainfield": tmp_field,
                "interp": tmp_interp,
            },
            input=pipeline.input,
            output=pipeline.caltables,
            label="crosshand_phase_freq",
        )

        # Smooth the solution
        recipe.add(
            "cab/casa_flagdata",
            "flag_phase",
            {
                "vis": prefix + ".Xf:msfile",
                "mode": "tfcrop",
                "ntime": "60s",
                "combinescans": True,
                "datacolumn": "CPARAM",
                "usewindowstats": "both",
                "flagbackup": False,
            },
            input=pipeline.input,
            output=pipeline.caltables,
            msdir=pipeline.caltables,
            label="flag_phase_freq",
        )

        # Solve for leakages (off-diagonal terms) using the unpolarized source
        # - first remove the DC of the frequency response and combine scans
        # if necessary to achieve desired SNR
        tmp_gtab = leak_caltablelist + [prefix + ".Kcrs", prefix + ".Xf"]
        tmp_field = leak_gainfieldlist + ["", ""]
        tmp_interp = leak_interplist + ["nearest", "nearest"]
        if freqsel != "":
            tmp_gtab = leak_caltablelist + [prefix + ".Kcrs", prefix + ".Xref", prefix + ".Xf"]
            tmp_field = leak_gainfieldlist + ["", "", ""]
            tmp_interp = leak_interplist + ["nearest", "nearest", "nearest"]
            recipe.add(
                "cab/casa_polcal",
                "leakage_ref",
                {
                    "vis": msname,
                    "caltable": prefix + ".Dref:output",
                    "field": leak_field,
                    "uvrange": config["uvrange"],
                    "solint": time_solint,
                    "combine": "",
                    "poltype": "D",
                    "refant": ref,
                    "spw": freqsel,
                    "gaintable": ["%s:output" % ct for ct in tmp_gtab],  # noqa: UP031
                    "gainfield": tmp_field,
                    "interp": tmp_interp,
                },
                input=pipeline.input,
                output=pipeline.caltables,
                label="leakage_ref",
            )
            tmp_gtab = leak_caltablelist + [prefix + ".Kcrs", prefix + ".Xref", prefix + ".Xf", prefix + ".Dref"]
            tmp_field = leak_gainfieldlist + ["", "", "", ""]
            tmp_interp = leak_interplist + ["nearest", "nearest", "nearest", "nearest"]
        recipe.add(
            "cab/casa_polcal",
            "leakage_freq",
            {
                "vis": msname,
                "caltable": prefix + ".Df:output",
                "field": leak_field,
                "uvrange": config["uvrange"],
                "solint": time_solint,
                "combine": "scan",
                "poltype": "Df",
                "refant": ref,
                "gaintable": ["%s:output" % ct for ct in tmp_gtab],  # noqa: UP031
                "gainfield": tmp_field,
                "interp": tmp_interp,
            },
            input=pipeline.input,
            output=pipeline.caltables,
            label="leakage_freq",
        )

        if config["plotgains"]:
            plotdir = os.path.join(pipeline.diagnostic_plots, "polcal")
            if not os.path.exists(plotdir):
                os.mkdir(plotdir)
            plotgains(recipe, pipeline, plotdir, leak_field, prefix + ".Df", i, "Df")
            recipe.run()
            recipe.jobs = []
            if os.path.exists(os.path.join(plotdir, prefix + ".Df.html")):
                os.rename(os.path.join(plotdir, prefix + ".Df.html"), os.path.join(plotdir, prefix + ".Df_before_flag.html"))
            if os.path.exists(os.path.join(plotdir, prefix + ".Df.png")):
                os.rename(os.path.join(plotdir, prefix + ".Df.png"), os.path.join(plotdir, prefix + ".Df_before_flag.png"))

        # Clip solutions
        recipe.add(
            "cab/casa_flagdata",
            "flag_leakage",
            {
                "vis": prefix + ".Df:msfile",
                "mode": "clip",
                "clipminmax": [-0.6, 0.6],
                "datacolumn": "CPARAM",
                "flagbackup": False,
            },
            input=pipeline.input,
            output=pipeline.caltables,
            msdir=pipeline.caltables,
            label="flag_leakage",
        )

        recipe.run()
        recipe.jobs = []
    else:
        caracal.log.info("Reusing existing tables as requested")

    applycal_recipes = callibs.new_callib()
    for _gt, _fldmap, _interp, _calwt, _field in zip(gaintables, fields, interps, calwts, applyfields):
        callibs.add_callib_recipe(applycal_recipes, _gt, _interp, _fldmap, calwt=_calwt, field=_field)
    pipeline.save_callib(applycal_recipes, prefix)

    if config["plotgains"]:
        plotdir = os.path.join(pipeline.diagnostic_plots, "polcal")
        if not os.path.exists(plotdir):
            os.mkdir(plotdir)
        for ix, gt in enumerate(gfields):
            plotgains(recipe, pipeline, plotdir, gt, gaintables[ix], i, terms[ix])

    if config["apply_pcal"]:
        for ff in config["applyto"]:
            fld = ",".join(getattr(pipeline, ff)[i])
            _, (caltablelist, gainfieldlist, interplist, calwtlist, applylist) = callibs.resolve_calibration_library(  # noqa: RUF059
                pipeline,
                prefix_msbase,
                config["otfcal"]["callib"],
                config["otfcal"]["label_cal"],
                [fld],
                default_interpolation_types=config["otfcal"]["interpolation"],
            )

            _, (pcaltablelist, pgainfieldlist, pinterplist, pcalwtlist, papplylist) = callibs.resolve_calibration_library(pipeline, prefix_msbase, "", config["label_cal"], [fld])  # noqa: RUF059
            pcal = caltablelist + pcaltablelist
            pgain = gainfieldlist + pgainfieldlist
            pinter = interplist + pinterplist
            pcalwt = calwtlist + pcalwtlist
            recipe.add(
                "cab/casa_applycal",
                "apply_caltables_" + str(ff),
                {
                    "vis": msname,
                    "field": fld,
                    "calwt": pcalwt,
                    "gaintable": ["%s:output" % ct for ct in pcal],  # noqa: UP031
                    "gainfield": pgain,
                    "interp": pinter,
                    "parang": True,
                },
                input=pipeline.input,
                output=pipeline.caltables,
                label="Apply_caltables_" + str(ff),
            )


def xcal_model_xcal_leak(
    msname,
    msinfo,
    prefix_msbase,
    recipe,
    config,
    pipeline,
    i,
    prefix,
    ref,
    polarized_calibrators,
    caltablelist,
    gainfieldlist,
    interplist,
    calwtlist,
    applylist,
):
    field = ",".join(getattr(pipeline, config["pol_calib"])[i])
    scandur = scan_length(msinfo, field)

    freqsel = config.get("freqsel")
    gain_solint = config.get("gain_solint")
    time_solint = config.get("time_solint")

    gaintables = [prefix + ".Gpol1", prefix + ".Kcrs", prefix + ".Xf", prefix + ".Df0gen"]
    interps = ["linear", "nearest", "nearest", "nearest"]
    fields = [field, "", "", ""]
    calwts = [True, False, False, False]
    applyfields = [field, "", "", ""]
    gfields = [field, field, field, field]
    terms = ["G", "KCROSS", "Xf", "Df0gen"]

    if freqsel != "":
        gaintables = [prefix + ".Gpol1", prefix + ".Kcrs", prefix + ".Xref", prefix + ".Xf", prefix + ".Df0gen"]
        interps = ["linear", "nearest", "nearest", "nearest", "nearest"]
        fields = [field, "", "", "", ""]
        calwts = [True, False, False, False, False]
        applyfields = [field, "", "", "", ""]
        gfields = [field, field, field, field, field]
        terms = ["G", "KCROSS", "Xref", "Xf", "Df0gen"]

    docal = config["reuse_existing_tables"]
    if docal:
        for cal in gaintables:
            if not os.path.exists(os.path.join(pipeline.caltables, cal)):
                caracal.log.info("No polcal table found in %s" % str(os.path.join(pipeline.caltables, cal)))  # noqa: UP031
                docal = False

    if not docal:
        msdict = pipeline.get_msinfo(msname)
        chfr = msdict["SPW"]["CHAN_FREQ"]
        firstchanfreq = [ss[0] for ss in chfr]
        lastchanfreq = [ss[-1] for ss in chfr]
        meanchanfreq = (firstchanfreq[0] + lastchanfreq[0]) / 2.0 / 1.0e9
        spix = polarized_calibrators[field]["spix"]
        polindex = polarized_calibrators[field]["polindex"][0]
        polangle = polarized_calibrators[field]["polangle"][0]
        c = numpy.sqrt(pow(numpy.tan(2 * polangle), 2) + 1)
        istokes = model_stokes_i(polarized_calibrators[field], meanchanfreq)
        qstokes = polindex * istokes / c
        ustokes = polindex * istokes * numpy.tan(2 * polangle) / c
        vstokes = 0
        S = [istokes, qstokes, ustokes, vstokes]

        recipe.add(
            "cab/casa_setjy",
            "set_model_%d" % 0,  # noqa: UP031
            {
                "msname": msname,
                "usescratch": True,
                "field": field,
                "standard": "manual",
                "fluxdensity": polarized_calibrators[field]["fluxdensity"],
                "spix": spix,
                "reffreq": polarized_calibrators[field]["reffreq"],
                "polindex": polindex,
                "polangle": polangle,
            },
            input=pipeline.input,
            output=pipeline.output,
            label="set_model_%d" % 0,  # noqa: UP031
        )

        gain_opts = {
            "vis": msname,
            "caltable": prefix + ".Gpol1:output",
            "field": field,
            "uvrange": config["uvrange"],
            "refant": ref,
            "solint": gain_solint,
            "combine": "",
            "parang": True,
            "gaintype": "G",
            "calmode": "ap",
            "spw": "",
        }
        if caltablelist:
            gain_opts.update({
                "gaintable": ["%s:output" % ct for ct in caltablelist],  # noqa: UP031
                "gainfield": gainfieldlist,
                "interp": interplist,
            })

        recipe.add(
            "cab/casa_gaincal",
            "gain_xcal",
            gain_opts,
            input=pipeline.input,
            output=pipeline.caltables,
            label="gain_xcal",
        )

        tmp_gtab = caltablelist + [prefix + ".Gpol1"]
        tmp_field = gainfieldlist + [""]
        tmp_interp = interplist + ["linear"]
        recipe.add(
            "cab/casa_gaincal",
            "crosshand_delay",
            {
                "vis": msname,
                "caltable": prefix + ".Kcrs:output",
                "field": field,
                "uvrange": config["uvrange"],
                "refant": ref,
                "solint": time_solint,
                "combine": "",
                "parang": True,
                "gaintype": "KCROSS",
                "spw": "",
                "gaintable": ["%s:output" % ct for ct in tmp_gtab],  # noqa: UP031
                "gainfield": tmp_field,
                "interp": tmp_interp,
            },
            input=pipeline.input,
            output=pipeline.caltables,
            label="crosshand_delay",
        )

        tmp_gtab = caltablelist + [prefix + ".Gpol1", prefix + ".Kcrs"]
        tmp_field = gainfieldlist + ["", ""]
        tmp_interp = interplist + ["linear", "nearest"]

        if freqsel != "":
            recipe.add(
                "cab/casa_polcal",
                "crosshand_phase_ref",
                {
                    "vis": msname,
                    "caltable": prefix + ".Xref:output",
                    "field": field,
                    "uvrange": config["uvrange"],
                    "solint": time_solint,
                    "combine": "",
                    "poltype": "Xf",
                    "refant": ref,
                    "spw": freqsel,
                    "gaintable": ["%s:output" % ct for ct in tmp_gtab],  # noqa: UP031
                    "gainfield": tmp_field,
                    "interp": tmp_interp,
                },
                input=pipeline.input,
                output=pipeline.caltables,
                label="crosshand_phase_ref",
            )

            tmp_gtab = caltablelist + [prefix + ".Gpol1", prefix + ".Kcrs", prefix + ".Xref"]
            tmp_field = gainfieldlist + ["", "", ""]
            tmp_interp = interplist + ["linear", "nearest", "nearest"]

        recipe.add(
            "cab/casa_polcal",
            "crosshand_phase_freq",
            {
                "vis": msname,
                "caltable": prefix + ".Xf:output",
                "field": field,
                "uvrange": config["uvrange"],
                "solint": time_solint,
                "combine": "scan",
                "poltype": "Xf",
                "refant": ref,
                "gaintable": ["%s:output" % ct for ct in tmp_gtab],  # noqa: UP031
                "gainfield": tmp_field,
                "interp": tmp_interp,
            },
            input=pipeline.input,
            output=pipeline.caltables,
            label="crosshand_phase_freq",
        )

        recipe.add(
            "cab/casa_flagdata",
            "flag_phase",
            {
                "vis": prefix + ".Xf:msfile",
                "mode": "tfcrop",
                "ntime": "60s",
                "combinescans": True,
                "datacolumn": "CPARAM",
                "usewindowstats": "both",
                "flagbackup": False,
            },
            input=pipeline.input,
            output=pipeline.caltables,
            msdir=pipeline.caltables,
            label="flag_phase_freq",
        )

        tmp_gtab = caltablelist + [prefix + ".Gpol1", prefix + ".Kcrs", prefix + ".Xf"]
        tmp_field = gainfieldlist + ["", "", ""]
        tmp_interp = interplist + ["linear", "nearest", "nearest"]
        if freqsel != "":
            tmp_gtab = caltablelist + [prefix + ".Gpol1", prefix + ".Kcrs", prefix + ".Xref", prefix + ".Xf"]
            tmp_field = gainfieldlist + ["", "", "", ""]
            tmp_interp = interplist + ["linear", "nearest", "nearest", "nearest"]

        recipe.add(
            "cab/casa_polcal",
            "leakage",
            {
                "vis": msname,
                "caltable": prefix + ".Df0gen:output",
                "field": field,
                "uvrange": config["uvrange"],
                "solint": time_solint,
                "spw": "",
                "combine": "obs,scan",
                "preavg": scandur,
                "poltype": "Dflls",
                "refant": "",
                "smodel": S,
                "gaintable": ["%s:output" % ct for ct in tmp_gtab],  # noqa: UP031
                "gainfield": tmp_field,
                "interp": tmp_interp,
            },
            input=pipeline.input,
            output=pipeline.caltables,
            label="leakage",
        )

        if config["plotgains"]:
            plotdir = os.path.join(pipeline.diagnostic_plots, "polcal")
            if not os.path.exists(plotdir):
                os.mkdir(plotdir)
            plotgains(recipe, pipeline, plotdir, field, prefix + ".Df0gen", i, "Df0gen")
            recipe.run()
            recipe.jobs = []
            if os.path.exists(os.path.join(plotdir, prefix + ".Df0gen.html")):
                os.rename(
                    os.path.join(plotdir, prefix + ".Df0gen.html"),
                    os.path.join(plotdir, prefix + ".Df0gen_before_flag.html"),
                )
            if os.path.exists(os.path.join(plotdir, prefix + ".Df0gen.png")):
                os.rename(
                    os.path.join(plotdir, prefix + ".Df0gen.png"),
                    os.path.join(plotdir, prefix + ".Df0gen_before_flag.png"),
                )

        # Clip solutions
        recipe.add(
            "cab/casa_flagdata",
            "flag_leakage",
            {
                "vis": prefix + ".Df0gen:msfile",
                "mode": "clip",
                "clipminmax": [-0.9, 0.9],
                "datacolumn": "CPARAM",
                "flagbackup": False,
            },
            input=pipeline.input,
            output=pipeline.caltables,
            msdir=pipeline.caltables,
            label="flag_leakage",
        )
    else:
        caracal.log.info("Reusing existing tables as requested")

    applycal_recipes = callibs.new_callib()
    for _gt, _fldmap, _interp, _calwt, _field in zip(gaintables, fields, interps, calwts, applyfields):
        callibs.add_callib_recipe(applycal_recipes, _gt, _interp, _fldmap, calwt=_calwt, field=_field)
    pipeline.save_callib(applycal_recipes, prefix)

    if config["plotgains"]:
        plotdir = os.path.join(pipeline.diagnostic_plots, "polcal")
        if not os.path.exists(plotdir):
            os.mkdir(plotdir)
        for ix, gt in enumerate(gfields):
            plotgains(recipe, pipeline, plotdir, gt, gaintables[ix], i, terms[ix])

    if config["apply_pcal"]:
        for ff in config["applyto"]:
            fld = ",".join(getattr(pipeline, ff)[i])
            _, (caltablelist, gainfieldlist, interplist, calwtlist, applylist) = callibs.resolve_calibration_library(  # noqa: RUF059
                pipeline,
                prefix_msbase,
                config["otfcal"]["callib"],
                config["otfcal"]["label_cal"],
                [fld],
                default_interpolation_types=config["otfcal"]["interpolation"],
            )
            _, (pcaltablelist, pgainfieldlist, pinterplist, pcalwtlist, papplylist) = callibs.resolve_calibration_library(pipeline, prefix_msbase, "", config["label_cal"], [fld])  # noqa: RUF059
            pcal = caltablelist + pcaltablelist
            pgain = gainfieldlist + pgainfieldlist
            pinter = interplist + pinterplist
            pcalwt = calwtlist + pcalwtlist
            recipe.add(
                "cab/casa_applycal",
                "apply_caltables_" + str(ff),
                {
                    "vis": msname,
                    "field": fld,
                    "calwt": pcalwt,
                    "gaintable": ["%s:output" % ct for ct in pcal],  # noqa: UP031
                    "gainfield": pgain,
                    "interp": pinter,
                    "parang": True,
                },
                input=pipeline.input,
                output=pipeline.caltables,
                label="Apply_caltables_" + str(ff),
            )


def xcal_from_pa_xcal_leak(
    msname,
    msinfo,
    prefix_msbase,
    recipe,
    config,
    pipeline,
    i,
    prefix,
    ref,
    caltablelist,
    gainfieldlist,
    interplist,
    calwtlist,
    applylist,
):
    field = ",".join(getattr(pipeline, config["pol_calib"])[i])
    scandur = scan_length(msinfo, field)

    gain_solint = config.get("gain_solint")
    time_solint = config.get("time_solint")

    gaintables = [prefix + ".Gpol2", prefix + ".Gxyamp", prefix + ".Kcrs", prefix + ".Xfparang", prefix + ".Df0gen"]
    interps = ["linear", "linear", "nearest", "nearest", "nearest"]
    fields = ["", "", "", "", ""]
    calwts = [True, True, False, False, False]
    applyfields = [
        field,
        ",".join(set(pipeline.fcal[i] + pipeline.bpcal[i] + pipeline.gcal[i] + pipeline.target[i])),
        "",
        "",
        "",
    ]
    gfields = [field, field, field, field, field]
    terms = ["G", "G", "KCROSS", "Xf", "Df0gen"]

    docal = config["reuse_existing_tables"]
    if docal:
        for cal in gaintables:
            if not os.path.exists(os.path.join(pipeline.caltables, cal)):
                caracal.log.info("No polcal table found in %s" % str(os.path.join(pipeline.caltables, cal)))  # noqa: UP031
                docal = False

    if not docal:
        gain_opts = {
            "vis": msname,
            "caltable": prefix + ".Gpol1:output",
            "field": field,
            "uvrange": config["uvrange"],
            "refant": ref,
            "solint": gain_solint,
            "combine": "",
            "parang": False,
            "gaintype": "G",
            "calmode": "ap",
            "spw": "",
            "refantmode": "strict",
            "smodel": ["1", "0", "0", "0"],
        }
        if caltablelist:
            gain_opts.update({
                "gaintable": ["%s:output" % ct for ct in caltablelist],  # noqa: UP031
                "gainfield": gainfieldlist,
                "interp": interplist,
            })
        recipe.add(
            "cab/casa_gaincal",
            "gain_xcal_1",
            gain_opts,
            input=pipeline.input,
            output=pipeline.caltables,
            label="gain_xcal_1",
        )

        shutil.rmtree(os.path.join(pipeline.caltables, prefix + ".Gpol1a"), ignore_errors=True)

        # Extrapolate QU by fitting the gain at different PAs, save results in prefix + '_S1_from_QUfit:output'
        recipe.add(
            "cab/casa_polfromgain",
            "QU_from_gain",
            {
                "vis": msname,
                "tablein": prefix + ".Gpol1:output",
                "caltable": prefix + ".Gpol1a:output",
                "save_result": prefix + "_S1_from_QUfit:output",
            },
            input=pipeline.input,
            output=pipeline.caltables,
            label="QU_from_gain",
        )
        recipe.run()
        recipe.jobs = []

        # We search for the scan where the polarization signal is minimum in XX and YY
        # (i.e., maximum in XY and YX):
        recipe.add(
            "cab/pycasacore",
            "select_best_scan",
            {
                "msname": msname,
                "script": f"""
import json
import os
from casacore.tables import table as tb
import numpy

OUTPUT=os.environ['OUTPUT']
ext_prefix = os.path.join(OUTPUT, '{prefix}')
with tb(ext_prefix + '.Gpol1') as t:
    scans = t.getcol('SCAN_NUMBER')
    gains = numpy.squeeze(t.getcol('CPARAM'))
    t.close()
scanlist = numpy.array(list(set(scans)))
ratios = numpy.zeros(len(scanlist))

for si, s in enumerate(scanlist):
    filt = scans == s
    ratio = numpy.sqrt(
        numpy.average(numpy.power(numpy.abs(gains[filt, 0]) / numpy.abs(gains[filt, 1]) - 1.0, 2.0))
    )
    ratios[si] = ratio
outfile = ext_prefix + '_bestscan.json'
bestscidx = numpy.argmin(ratios)
bestscan = scanlist[bestscidx]
bestscan=int(bestscan)
with open(outfile, 'w') as json_file:
    json.dump({{'bestscan': bestscan}}, json_file, indent=4)
""",
            },
            input=pipeline.caltables,
            output=pipeline.caltables,
            label="select_best_scan",
        )

        recipe.run()
        recipe.jobs = []

        with open(os.path.join(pipeline.caltables, prefix) + "_bestscan.json") as json_file:
            data = json.load(json_file)
            bestscan = data["bestscan"]

        # Kcross
        tmp_gtab = caltablelist + [prefix + ".Gpol1"]
        tmp_field = gainfieldlist + [""]
        tmp_interp = interplist + ["linear"]
        recipe.add(
            "cab/casa_gaincal",
            "crosshand_delay",
            {
                "vis": msname,
                "caltable": prefix + ".Kcrs:output",
                "field": field,
                "uvrange": config["uvrange"],
                "refant": ref,
                "refantmode": "strict",
                "solint": time_solint,
                "scan": str(bestscan),
                "gaintype": "KCROSS",
                "smodel": ["1", "0", "1", "0"],
                "selectdata": True,
                "spw": "",
                "gaintable": ["%s:output" % ct for ct in tmp_gtab],  # noqa: UP031
                "gainfield": tmp_field,
                "interp": tmp_interp,
            },
            input=pipeline.input,
            output=pipeline.caltables,
            label="crosshand_delay",
        )

        recipe.run()
        recipe.jobs = []

        # Read the smodel=[1,Q,U,0] of xcal from prefix + '_S1_from_QUfit'
        if os.path.isfile(pipeline.output + "/caltables/" + prefix + "_S1_from_QUfit"):
            with open(pipeline.output + "/caltables/" + prefix + "_S1_from_QUfit", "rb") as stdr:
                S1 = pickle.load(stdr, encoding="latin1")

            S1 = S1[field]["SpwAve"]
            caracal.log.info("First [I,Q,U,V] fitted model (with I=1 and Q, U fractional): %s" % S1)  # noqa: UP031
        else:
            raise RuntimeError("Cannot find S1")

        # Calibrate the abs phase and a better smodel for xcal, saved in prefix + '_S2_from_polcal'
        tmp_gtab = caltablelist + [prefix + ".Gpol1", prefix + ".Kcrs"]
        tmp_field = gainfieldlist + ["", ""]
        tmp_interp = interplist + ["linear", "nearest"]
        recipe.add(
            "cab/casa_polcal",
            "crosshand_phase_QU_fit",
            {
                "vis": msname,
                "caltable": prefix + ".Xfparang:output",
                "field": field,
                "uvrange": config["uvrange"],
                "spw": "",
                "poltype": "Xfparang+QU",
                "solint": time_solint,
                "combine": "scan,obs",
                "preavg": scandur,
                "smodel": S1,
                "save_result": prefix + "_S2_from_polcal:output",
                "gaintable": ["%s:output" % ct for ct in tmp_gtab],  # noqa: UP031
                "gainfield": tmp_field,
                "interp": tmp_interp,
            },
            input=pipeline.input,
            output=pipeline.caltables,
            label="crosshand_phase_QU_fit",
        )

        # Smooth the solutions
        recipe.add(
            "cab/casa_flagdata",
            "flag_phase",
            {
                "vis": prefix + ".Xfparang:msfile",
                "mode": "tfcrop",
                "ntime": "60s",
                "combinescans": True,
                "datacolumn": "CPARAM",
                "usewindowstats": "both",
                "flagbackup": False,
            },
            input=pipeline.input,
            output=pipeline.caltables,
            msdir=pipeline.caltables,
            label="flag_phase_freq",
        )

        recipe.run()
        recipe.jobs = []

        # Read the new xcal smodel
        if os.path.isfile(pipeline.output + "/caltables/" + prefix + "_S2_from_polcal"):
            with open(pipeline.output + "/caltables/" + prefix + "_S2_from_polcal", "rb") as stdr:
                S2 = pickle.load(stdr, encoding="latin1")
            S2 = S2[field]["SpwAve"].tolist()
            caracal.log.info("Second [I,Q,U,V] fitted model (with I=1 and Q, U fractional): %s" % S2)  # noqa: UP031
        else:
            raise RuntimeError("Cannot find " + pipeline.output + "/caltables/" + prefix + "_S2_from_polcal")

        # Re-calibrate the gain amp and phase of xcal assuming the last smodel
        gain2_opts = {
            "vis": msname,
            "caltable": prefix + ".Gpol2:output",
            "field": field,
            "uvrange": config["uvrange"],
            "refant": ref,
            "solint": gain_solint,
            "combine": "",
            "parang": True,
            "gaintype": "G",
            "calmode": "ap",
            "spw": "",
            "refantmode": "strict",
            "smodel": S2,
        }
        if caltablelist:
            gain2_opts.update({
                "gaintable": ["%s:output" % ct for ct in caltablelist],  # noqa: UP031
                "gainfield": gainfieldlist,
                "interp": interplist,
            })
        recipe.add(
            "cab/casa_gaincal",
            "gain_xcal_2",
            gain2_opts,
            input=pipeline.input,
            output=pipeline.caltables,
            label="gain_xcal_2",
        )

        # LEAKAGE
        tmp_gtab = caltablelist + [prefix + ".Gpol2", prefix + ".Kcrs", prefix + ".Xfparang"]
        tmp_field = gainfieldlist + ["", "", ""]
        tmp_interp = interplist + ["linear", "nearest", "nearest"]
        recipe.add(
            "cab/casa_polcal",
            "leakage",
            {
                "vis": msname,
                "caltable": prefix + ".Df0gen:output",
                "field": field,
                "uvrange": config["uvrange"],
                "solint": time_solint,
                "spw": "",
                "combine": "obs,scan",
                "preavg": scandur,
                "poltype": "Dflls",
                "refant": "",
                "smodel": S2,
                "gaintable": ["%s:output" % ct for ct in tmp_gtab],  # noqa: UP031
                "gainfield": tmp_field,
                "interp": tmp_interp,
            },
            input=pipeline.input,
            output=pipeline.caltables,
            label="leakage",
        )

        if config["plotgains"]:
            plotdir = os.path.join(pipeline.diagnostic_plots, "polcal")
            if not os.path.exists(plotdir):
                os.mkdir(plotdir)
            plotgains(recipe, pipeline, plotdir, field, prefix + ".Df0gen", i, "Df0gen")
            recipe.run()
            recipe.jobs = []
            if os.path.exists(os.path.join(plotdir, prefix + ".Df0gen.html")):
                os.rename(
                    os.path.join(plotdir, prefix + ".Df0gen.html"),
                    os.path.join(plotdir, prefix + ".Df0gen_before_flag.html"),
                )
            if os.path.exists(os.path.join(plotdir, prefix + ".Df0gen.png")):
                os.rename(
                    os.path.join(plotdir, prefix + ".Df0gen.png"),
                    os.path.join(plotdir, prefix + ".Df0gen_before_flag.png"),
                )

        # Clip solutions
        recipe.add(
            "cab/casa_flagdata",
            "flag_leakage",
            {
                "vis": prefix + ".Df0gen:msfile",
                "mode": "clip",
                "clipminmax": [-0.9, 0.9],
                "datacolumn": "CPARAM",
                "flagbackup": False,
            },
            input=pipeline.input,
            output=pipeline.caltables,
            msdir=pipeline.caltables,
            label="flag_leakage",
        )

        # solve for global normalized gain amp (to get X/Y ratios) on xcal (TO APPLY ON TARGET)
        # amp-only and normalized, so only X/Y amp ratios matter
        tmp_gtab = caltablelist + [prefix + ".Kcrs", prefix + ".Xfparang", prefix + ".Df0gen"]
        tmp_field = gainfieldlist + ["", "", ""]
        tmp_interp = interplist + ["nearest", "nearest", "nearest"]
        recipe.add(
            "cab/casa_gaincal",
            "norm_gain_for_target",
            {
                "vis": msname,
                "caltable": prefix + ".Gxyamp:output",
                "field": field,
                "uvrange": config["uvrange"],
                "refant": ref,
                "refantmode": "strict",
                "solint": "inf",
                "combine": "scan,obs",
                "gaintype": "G",
                "smodel": S2,
                "calmode": "a",
                "gaintable": ["%s:output" % ct for ct in tmp_gtab],  # noqa: UP031
                "gainfield": tmp_field,
                "interp": tmp_interp,
                "solnorm": True,
                "parang": True,
            },
            input=pipeline.input,
            output=pipeline.caltables,
            label="norm_gain_for_target",
        )
        recipe.run()
        recipe.jobs = []

    else:
        caracal.log.info("Reusing existing tables as requested")

    applycal_recipes = callibs.new_callib()
    for _gt, _fldmap, _interp, _calwt, _field in zip(gaintables, fields, interps, calwts, applyfields):
        callibs.add_callib_recipe(applycal_recipes, _gt, _interp, _fldmap, calwt=_calwt, field=_field)
    pipeline.save_callib(applycal_recipes, prefix)

    if config["plotgains"]:
        plotdir = os.path.join(pipeline.diagnostic_plots, "polcal")
        if not os.path.exists(plotdir):
            os.mkdir(plotdir)
        for ix, gt in enumerate(gfields):
            plotgains(recipe, pipeline, plotdir, gt, gaintables[ix], i, terms[ix])

    if config["apply_pcal"]:
        for ff in config["applyto"]:
            fld = ",".join(getattr(pipeline, ff)[i])
            _, (caltablelist, gainfieldlist, interplist, calwtlist, applylist) = callibs.resolve_calibration_library(  # noqa: RUF059
                pipeline,
                prefix_msbase,
                config["otfcal"]["callib"],
                config["otfcal"]["label_cal"],
                [fld],
                default_interpolation_types=config["otfcal"]["interpolation"],
            )
            _, (pcaltablelist, pgainfieldlist, pinterplist, pcalwtlist, papplylist) = callibs.resolve_calibration_library(pipeline, prefix_msbase, "", config["label_cal"], [fld])  # noqa: RUF059
            pcal = caltablelist + pcaltablelist
            pgain = gainfieldlist + pgainfieldlist
            pinter = interplist + pinterplist
            pcalwt = calwtlist + pcalwtlist
            recipe.add(
                "cab/casa_applycal",
                "apply_caltables_" + str(ff),
                {
                    "vis": msname,
                    "field": fld,
                    "calwt": pcalwt,
                    "gaintable": ["%s:output" % ct for ct in pcal],  # noqa: UP031
                    "gainfield": pgain,
                    "interp": pinter,
                    "parang": True,
                },
                input=pipeline.input,
                output=pipeline.caltables,
                label="Apply_caltables_" + str(ff),
            )


def calib_only_leakage(
    msname,
    msinfo,
    prefix_msbase,
    recipe,
    config,
    pipeline,
    i,
    prefix,
    ref,
    leak_caltablelist,
    leak_gainfieldlist,
    leak_interplist,
    leak_calwtlist,
    leak_applylist,
):
    leak_field = ",".join(getattr(pipeline, config["leakage_calib"])[i])

    time_solint = config.get("time_solint")

    gaintables = [prefix + ".Df"]
    interps = ["nearest"]
    fields = [""]
    calwts = [False]
    applyfields = [""]
    gfields = [leak_field]
    terms = ["Df"]

    docal = config["reuse_existing_tables"]
    if docal:
        for cal in gaintables:
            if not os.path.exists(os.path.join(pipeline.caltables, cal)):
                caracal.log.info("No polcal table found in %s" % str(os.path.join(pipeline.caltables, cal)))  # noqa: UP031
                docal = False

    if not docal:
        if pipeline.enable_task(config, "set_model_leakage"):
            if config["set_model_leakage"]["unity"]:
                opts = {
                    "vis": msname,
                    "field": leak_field,
                    "standard": "manual",
                    "scalebychan": True,
                    "usescratch": True,
                }
            else:
                modelsky = utils.find_in_native_calibrators(msinfo, leak_field, mode="sky")
                modelpoint = utils.find_in_native_calibrators(msinfo, leak_field, mode="mod")
                standard = utils.find_in_casa_calibrators(msinfo, leak_field)
                if config["set_model_leakage"]["meerkat_skymodel"] and modelsky:
                    # use local sky model of calibrator field if exists
                    opts = {
                        "skymodel": modelsky,
                        "msname": msname,
                        "field-id": utils.get_field_id(msinfo, leak_field)[0],
                        "threads": config["set_model_leakage"]["threads"],
                        "mode": "simulate",
                        "tile-size": config["set_model_leakage"]["tile_size"],
                        "column": "MODEL_DATA",
                    }
                elif modelpoint:  # spectral model if specified in our standard
                    opts = {
                        "vis": msname,
                        "field": leak_field,
                        "standard": "manual",
                        "fluxdensity": modelpoint["I"],
                        "reffreq": "{0:f}GHz".format(modelpoint["ref"] / 1e9),  # noqa: UP030
                        "spix": [modelpoint[a] for a in "abcd"],
                        "scalebychan": True,
                        "usescratch": True,
                    }
                elif standard:  # NRAO model otherwise
                    opts = {
                        "vis": msname,
                        "field": leak_field,
                        "standard": standard,
                        "usescratch": True,
                        "scalebychan": True,
                    }
                else:
                    raise RuntimeError(f'The flux calibrator field "{leak_field}" could not be found in our database or in the CASA NRAO database')
            step = f"set_model_cal-{i:d}"
            cabtouse = "cab/casa_setjy"
            recipe.add(
                cabtouse if "skymodel" not in opts else "cab/simulator",
                step,
                opts,
                input=pipeline.input,
                output=pipeline.output,
                label=f"{step:s}:: Set jansky ms={msname:s}",
            )

        recipe.add(
            "cab/casa_polcal",
            "leakage_freq",
            {
                "vis": msname,
                "caltable": prefix + ".Df:output",
                "field": leak_field,
                "uvrange": config["uvrange"],
                "solint": time_solint,
                "combine": "scan",
                "poltype": "Df",
                "refant": ref,
                "gaintable": ["%s:output" % ct for ct in leak_caltablelist],  # noqa: UP031
                "gainfield": leak_gainfieldlist,
                "interp": leak_interplist,
            },
            input=pipeline.input,
            output=pipeline.caltables,
            label="leakage_freq",
        )

        if config["plotgains"]:
            plotdir = os.path.join(pipeline.diagnostic_plots, "polcal")
            if not os.path.exists(plotdir):
                os.mkdir(plotdir)
            plotgains(recipe, pipeline, plotdir, leak_field, prefix + ".Df", i, "Df")
            recipe.run()
            recipe.jobs = []
            if os.path.exists(os.path.join(plotdir, prefix + ".Df.html")):
                os.rename(os.path.join(plotdir, prefix + ".Df.html"), os.path.join(plotdir, prefix + ".Df_before_flag.html"))
            if os.path.exists(os.path.join(plotdir, prefix + ".Df.png")):
                os.rename(os.path.join(plotdir, prefix + ".Df.png"), os.path.join(plotdir, prefix + ".Df_before_flag.png"))

        # Clip solutions
        recipe.add(
            "cab/casa_flagdata",
            "flag_leakage",
            {
                "vis": prefix + ".Df:msfile",
                "mode": "clip",
                "clipminmax": [-0.6, 0.6],
                "datacolumn": "CPARAM",
                "flagbackup": False,
            },
            input=pipeline.input,
            output=pipeline.caltables,
            msdir=pipeline.caltables,
            label="flag_leakage",
        )

        recipe.run()
        recipe.jobs = []
    else:
        caracal.log.info("Reusing existing tables as requested")

    applycal_recipes = callibs.new_callib()
    for _gt, _fldmap, _interp, _calwt, _field in zip(gaintables, fields, interps, calwts, applyfields):
        callibs.add_callib_recipe(applycal_recipes, _gt, _interp, _fldmap, calwt=_calwt, field=_field)
    pipeline.save_callib(applycal_recipes, prefix)

    if config["plotgains"]:
        plotdir = os.path.join(pipeline.diagnostic_plots, "polcal")
        if not os.path.exists(plotdir):
            os.mkdir(plotdir)
        for ix, gt in enumerate(gfields):
            plotgains(recipe, pipeline, plotdir, gt, gaintables[ix], i, terms[ix])

    if config["apply_pcal"]:
        for ff in config["applyto"]:
            fld = ",".join(getattr(pipeline, ff)[i])
            _, (caltablelist, gainfieldlist, interplist, calwtlist, applylist) = callibs.resolve_calibration_library(  # noqa: RUF059
                pipeline, prefix_msbase, config["otfcal"]["callib"], config["otfcal"]["label_cal"], [fld]
            )
            _, (pcaltablelist, pgainfieldlist, pinterplist, pcalwtlist, papplylist) = callibs.resolve_calibration_library(pipeline, prefix_msbase, "", config["label_cal"], [fld])  # noqa: RUF059
            pcal = caltablelist + pcaltablelist
            pgain = gainfieldlist + pgainfieldlist
            pinter = interplist + pinterplist
            pcalwt = calwtlist + pcalwtlist
            recipe.add(
                "cab/casa_applycal",
                "apply_caltables_" + str(ff),
                {
                    "vis": msname,
                    "field": fld,
                    "calwt": pcalwt,
                    "gaintable": ["%s:output" % ct for ct in pcal],  # noqa: UP031
                    "gainfield": pgain,
                    "interp": pinter,
                    "parang": True,
                },
                input=pipeline.input,
                output=pipeline.caltables,
                label="Apply_caltables_" + str(ff),
            )


def plotgains(recipe, pipeline, plotdir, field_id, gtab, i, term):
    step = "plotgains-%s-%d-%s" % (term, i, gtab)  # noqa: UP031
    opts = {
        "table": gtab + ":msfile",
        "corr": "",
        "htmlname": gtab,
        "field": field_id,
    }
    if term in ["Xf", "Df0gen", "Dffls"]:
        opts.update({
            "xaxis": "channel",
        })
    elif term == "Dref":
        opts.update({
            "xaxis": "antenna1",
        })
    recipe.add(
        "cab/ragavi",
        step,
        opts,
        input=pipeline.input,
        msdir=pipeline.caltables,
        output=plotdir,
        label=f"{step:s}:: Plot gaincal phase",
    )


def worker(pipeline, recipe, config):
    wname = pipeline.CURRENT_WORKER
    flags_before_worker = f"{pipeline.prefix:s}_{wname:s}_before"
    flags_after_worker = f"{pipeline.prefix:s}_{wname:s}_after"
    label = config["label_cal"]
    label_in = config["label_in"]

    # loop over all MSs for this label
    for i, (msbase, prefix_msbase) in enumerate(zip(pipeline.msbasenames, pipeline.prefix_msbases)):
        msname = pipeline.form_msname(msbase, label_in)
        msinfo = pipeline.get_msinfo(msname)
        prefix = f"{pipeline.prefix_msbases[i]}-{label}"

        fields = []
        if pipeline.refant[i] in ["auto"]:
            refant = manants.get_refant(pipeline, recipe, prefix, msname, fields, pipeline.minbase[i], pipeline.maxdist[i], i)
            if refant:
                caracal.log.info("Auto selected ref antenna(s): refant")
            else:
                caracal.log.error("Cannot auto-select ref antenna(s). Set it manually.")

        else:
            refant = pipeline.refant[i]

        # Check if feeds are linear
        if not (set(msinfo["CORR"]["CORR_TYPE"]) & {"XX", "XY", "YX", "YY"}):
            raise RuntimeError("Cannot calibrate polarization! Allowed strategies are for linear feed data but correlation is: " + str(["XX", "XY", "YX", "YY"]))
        if config["pol_calib"] != "none":
            pol_calib = pipeline.config["obsconf"][config["pol_calib"]][i]
            if config["set_model_pol"]["enable"]:
                caracal.log.info("Setting model pol")
                if config["set_model_pol"]["nrao_model"]:
                    file_path = caracal.pckgdir + "/data/nrao_xcal.yml"
                    polarized_calibrators = yaml.safe_load(open(file_path, encoding="utf-8"))  # noqa: SIM115
                    polarized_calibrators["J1331+3030"] = polarized_calibrators["3C286"]
                    polarized_calibrators["J0521+1638"] = polarized_calibrators["3C138"]
                elif config["set_model_pol"]["taylor_legodi_model"]:
                    polarized_calibrators = dict.fromkeys(["NAME"])
                    polarized_calibrators[pol_calib] = utils.read_taylor_legodi_row(msinfo, pol_calib)
                    if pol_calib == "3C286":
                        polarized_calibrators["3C286"] = polarized_calibrators["J1331+3030"]
                    if pol_calib == "3C138":
                        polarized_calibrators["3C138"] = polarized_calibrators["J0521+1638"]
                elif len(config["set_model_pol"]["user_model"]) > 0:
                    polarized_calibrators[pol_calib] = config["set_model_pol"]["user_model"].split(",")
                else:
                    raise RuntimeError("No model specified for xcal!")
        else:
            pol_calib = "none"

        leakage_calib = ",".join(getattr(pipeline, config["leakage_calib"])[i])

        unpolarized_calibrators = [
            "PKS1934-63",
            "J1939-6342",
            "J1938-6341",
            "PKS 1934-638",
            "PKS 1934-63",
            "PKS1934-638",
            "PKS0408-65",
            "J0408-6545",
            "J0408-6544",
            "PKS 0408-65",
            "0407-658",
            "0408-658",
            "PKS 0408-658",
            "0408-65",
        ]
        # check if cross_callib needs to be applied
        if config["otfcal"]["enable"]:
            if pol_calib != "none":
                _, (caltablelist, gainfieldlist, interplist, calwtlist, applylist) = callibs.resolve_calibration_library(
                    pipeline,
                    prefix_msbase,
                    config["otfcal"]["callib"],
                    config["otfcal"]["label_cal"],
                    [pol_calib],
                    default_interpolation_types=config["otfcal"]["interpolation"],
                )
            _, (leak_caltablelist, leak_gainfieldlist, leak_interplist, leak_calwtlist, leak_applylist) = callibs.resolve_calibration_library(
                pipeline,
                prefix_msbase,
                config["otfcal"]["callib"],
                config["otfcal"]["label_cal"],
                [leakage_calib],
                default_interpolation_types=config["otfcal"]["interpolation"],
            )
        else:
            _, (caltablelist, gainfieldlist, interplist, calwtlist, applylist) = None, ([],) * 5
            _, (leak_caltablelist, leak_gainfieldlist, leak_interplist, leak_calwtlist, leak_applylist) = (
                None,
                ([],) * 5,
            )

        # Set -90 deg receptor angle rotation [if we are using MeerKAT data]
        if config["feed_angle_rotation"]:
            FAR = float(config["feed_angle_rotation"])
            recipe.add(
                "cab/pycasacore",
                "set_receptor_angle",
                {
                    "msname": msname,
                    "script": f"""
import numpy
import os
from casacore.tables import table as tb
MSDIR = os.environ["MSDIR"]
ms = os.path.join(MSDIR, '{msname:s}')
with tb(ms+'::FEED', readonly=False) as t:
    ang = t.getcol('RECEPTOR_ANGLE')
    ang[:, 0] = numpy.deg2rad({FAR})
    ang[:, 1] = numpy.deg2rad({FAR})
    t.putcol('RECEPTOR_ANGLE', ang)
    print('RECEPTOR_ANGLE has been rotated by %s degrees' % {FAR})
""",
                },
                input=pipeline.input,
                output=pipeline.output,
                label="set_receptor_angle",
            )

            recipe.run()
            recipe.jobs = []

        # save flags before and after
        if {"xcal", "gcal", "fcal", "target"}.intersection(config["applyto"]):
            # Write/rewind flag versions
            available_flagversions = manflags.get_flags(pipeline, msname)
            if config["rewind_flags"]["enable"]:
                if config["rewind_flags"]["mode"] == "reset_worker":
                    version = flags_before_worker
                    stop_if_missing = False
                elif config["rewind_flags"]["mode"] == "rewind_to_version":
                    version = config["rewind_flags"]["version"]
                    if version == "auto":
                        version = flags_before_worker
                    stop_if_missing = True
                if version in available_flagversions:
                    if (
                        flags_before_worker in available_flagversions
                        and available_flagversions.index(flags_before_worker) < available_flagversions.index(version)
                        and not config["overwrite_flagvers"]
                    ):
                        manflags.conflict(
                            "rewind_too_little",
                            pipeline,
                            wname,
                            msname,
                            config,
                            flags_before_worker,
                            flags_after_worker,
                        )
                    substep = f"version-{version:s}-ms{i:d}"
                    manflags.restore_cflags(pipeline, recipe, version, msname, cab_name=substep)
                    if version != available_flagversions[-1]:
                        substep = f"delete-flag_versions-after-{version:s}-ms{i:d}"
                        manflags.delete_cflags(
                            pipeline,
                            recipe,
                            available_flagversions[available_flagversions.index(version) + 1],
                            msname,
                            cab_name=substep,
                        )
                    if version != flags_before_worker:
                        substep = f"save-{flags_before_worker:s}-ms{i:d}"
                        manflags.add_cflags(
                            pipeline,
                            recipe,
                            flags_before_worker,
                            msname,
                            cab_name=substep,
                            overwrite=config["overwrite_flagvers"],
                        )
                elif stop_if_missing:
                    manflags.conflict(
                        "rewind_to_non_existing",
                        pipeline,
                        wname,
                        msname,
                        config,
                        flags_before_worker,
                        flags_after_worker,
                    )
                else:
                    substep = f"save-{flags_before_worker:s}-ms{i:d}"
                    manflags.add_cflags(
                        pipeline,
                        recipe,
                        flags_before_worker,
                        msname,
                        cab_name=substep,
                        overwrite=config["overwrite_flagvers"],
                    )
            else:
                if flags_before_worker in available_flagversions and not config["overwrite_flagvers"]:
                    manflags.conflict("would_overwrite_bw", pipeline, wname, msname, config, flags_before_worker, flags_after_worker)
                else:
                    substep = f"save-{flags_before_worker:s}-ms{i:d}"
                    manflags.add_cflags(
                        pipeline,
                        recipe,
                        flags_before_worker,
                        msname,
                        cab_name=substep,
                        overwrite=config["overwrite_flagvers"],
                    )

        # preliminary flags
        if config["extendflags"] and pol_calib != "none":
            recipe.add(
                "cab/casa_flagdata",
                "extend_flags_polcal",
                {
                    "vis": msname,
                    "mode": "extend",
                    "field": pol_calib,
                    "ntime": "60s",
                    "combinescans": True,
                    "growtime": 80.0,
                    "growfreq": 80.0,
                    "growaround": True,
                    "flagnearfreq": True,
                    "flagneartime": True,
                    "flagbackup": False,
                },
                input=pipeline.input,
                output=pipeline.output,
                label="extend_flags_polcal",
            )
            if pol_calib != leakage_calib:
                recipe.add(
                    "cab/casa_flagdata",
                    "extend_flags_polcal",
                    {
                        "vis": msname,
                        "mode": "extend",
                        "field": leakage_calib,
                        "ntime": "60s",
                        "combinescans": True,
                        "growtime": 80.0,
                        "growfreq": 80.0,
                        "growaround": True,
                        "flagnearfreq": True,
                        "flagneartime": True,
                        "flagbackup": False,
                    },
                    input=pipeline.input,
                    output=pipeline.output,
                    label="extend_flags_polcal",
                )
        caracal.log.info("Polarization calibration selection: leakage_calib={leakage_calib}, pol_calib={pol_calib}")
        # choose the strategy according to config parameters
        if leakage_calib in unpolarized_calibrators:
            if pol_calib != "none":
                # Using an unpolarized leakage calibrator together with a separate polarized
                # calibrator requires that a polarization model is enabled and configured.
                set_model_pol_cfg = config.get("set_model_pol") or {}
                if not set_model_pol_cfg.get("enable"):
                    raise RuntimeError(
                        "Configuration error: using a separate polarized calibrator (pol_calib != 'none') "
                        "together with an unpolarized leakage calibrator requires set_model_pol.enable = true "
                        "and a valid polarized model source. Please enable obsconf:set_model_pol and select "
                        "an appropriate model source, or change your leakage_calib / pol_calib settings."
                    )
                # Defensive check to avoid an UnboundLocalError if polarized_calibrators was not
                # prepared despite set_model_pol.enable being true.
                try:
                    polarized_calibrators  # noqa: B018
                except NameError as exc:
                    raise RuntimeError(
                        "Internal configuration error: polarized_calibrators is not defined even though "
                        "set_model_pol.enable is true. Please verify the polarization model configuration."
                    ) from exc
                caracal.log.info(
                    "You decided to calibrate the polarized angle with a polarized calibrator assuming a model for the calibrator and the leakage with an unpolarized calibrator."
                )
                xcal_model_fcal_leak(
                    msname,
                    msinfo,
                    prefix_msbase,
                    recipe,
                    config,
                    pipeline,
                    i,
                    prefix,
                    refant,
                    polarized_calibrators,
                    caltablelist,
                    gainfieldlist,
                    interplist,
                    calwtlist,
                    applylist,
                    leak_caltablelist,
                    leak_gainfieldlist,
                    leak_interplist,
                    leak_calwtlist,
                    leak_applylist,
                )
            elif pol_calib == "none":
                caracal.log.info("You decided to calibrate only the leakage with an unpolarized calibrator. This is experimental.")
                calib_only_leakage(
                    msname,
                    msinfo,
                    prefix_msbase,
                    recipe,
                    config,
                    pipeline,
                    i,
                    prefix,
                    refant,
                    leak_caltablelist,
                    leak_gainfieldlist,
                    leak_interplist,
                    leak_calwtlist,
                    leak_applylist,
                )
            else:
                raise RuntimeError(
                    f"Unable to determine pol_calib={config['pol_calib']}. Is your obsconf section configured properly?"
                    f"Your setting of pol_calib={config['pol_calib']} selects {pol_calib}."
                    "Alternatively, you can calibrate both leakage and polarization using a"
                    " (known or unknown) polarized source observed at several parallactic angles."
                    " Configure this source as obsconf:xcal, and leakage_calib=pol_calib=xcal."
                )
        elif leakage_calib == pol_calib:
            caracal.log.info("You decided to calibrate the polarized angle and leakage with a polarized calibrator.")
            idx = utils.get_field_id(msinfo, leakage_calib)[0]
            if config["set_model_pol"]["enable"]:
                caracal.log.info("Using a known model for the polarized calibrator.")
                xcal_model_xcal_leak(
                    msname,
                    msinfo,
                    prefix_msbase,
                    recipe,
                    config,
                    pipeline,
                    i,
                    prefix,
                    refant,
                    polarized_calibrators,
                    caltablelist,
                    gainfieldlist,
                    interplist,
                    calwtlist,
                    applylist,
                )
            else:
                if len(msinfo["SCAN"][str(idx)]) >= 3:
                    caracal.log.info("The model for the polarized calibrator will be derived from data.")
                    xcal_from_pa_xcal_leak(
                        msname,
                        msinfo,
                        prefix_msbase,
                        recipe,
                        config,
                        pipeline,
                        i,
                        prefix,
                        refant,
                        caltablelist,
                        gainfieldlist,
                        interplist,
                        calwtlist,
                        applylist,
                    )
                else:
                    raise RuntimeError("Cannot calibrate polarization! Insufficient number of scans for the pol calibrator.")
        else:
            raise RuntimeError(f"""Unable to determine a polarization calibration strategy. Supported strategies are:
                    1. Calibrate leakage using an unpolarized source 
                       ({", ".join(unpolarized_calibrators)})
                       , and polarization angle using a known polarized source).
                       This is usually achieved by setting leakage_cal=bpcal, pol_cal=xcal.
                    2. Calibrate both leakage and polarized angle with a (known or unknown) polarized source observed at
                       different parallactic angles. This is usually achieved by setting leakage_cal=xcal, pol_cal=xcal.
                       If the polarized source is unknown at least three scans are required.""")

        if pipeline.enable_task(config, "summary") and pol_calib != "none":
            step = f"summary-{label:s}-{i:d}"
            recipe.add(
                "cab/casa_flagdata",
                step,
                {
                    "vis": msname,
                    "mode": "summary",
                    "field": pol_calib,
                },
                input=pipeline.input,
                output=pipeline.output,
                label=f"{step:s}:: Flagging summary  ms={msname:s}",
            )

        recipe.run()
        recipe.jobs = []
