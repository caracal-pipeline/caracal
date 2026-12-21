import copy
import glob
import json
import os
import shutil

import numpy as np
import psutil
import stimela.dismissable as sdm
from astropy.io import fits
from casacore.tables import table
from stimela.pathformatter import pathformatter as spf

import caracal
from caracal.dispatch_crew import utils
from caracal.workers.utils import manage_flagsets as manflags

NAME = "Continuum Imaging and Self-calibration Loop"
LABEL = "selfcal"


# self_cal_iter_counter is used as a global variable.

# To split out continuum/<dir> from output/continuum/dir


def get_dir_path(string, pipeline):
    return string.split(pipeline.output)[1][1:]


def get_relative_path(path, pipeline):
    """Returns e.g. cubes/<dir> given output/cubes/<dir>"""
    return os.path.relpath(path, pipeline.output)


CUBICAL_OUT = {
    "CORRECTED_DATA": "sc",
    "CORR_DATA": "sc",
    "CORR_RES": "sr",
    "PA_DATA": "ac",
}

CUBICAL_MT = {
    "Gain2x2": "complex-2x2",
    "GainDiag": "complex-2x2",  # TODO:: Change this. Ask cubical to support this mode
    "GainDiagAmp": "complex-2x2",
    "GainDiagPhase": "phase-diag",
    "ComplexDiag": "complex-diag",
    "Fslope": "f-slope",
}

# QuartiCal gain types for CARACal's gain_matrix_type.
# GUESS: GainDiag -> diag_complex and Fslope -> delay are the closest QuartiCal
# equivalents of CubiCal's modes; not yet compared on data.
QUARTICAL_MT = {
    "Gain2x2": "complex",
    "GainDiag": "diag_complex",
    "GainDiagAmp": "amplitude",
    "GainDiagPhase": "phase",
    "Fslope": "delay",
}

# (product, column) QuartiCal writes for CARACal's output_data.
QUARTICAL_OUT = {
    "CORRECTED_DATA": ("corrected_data", "CORRECTED_DATA"),
    "CORR_DATA": ("corrected_data", "CORRECTED_DATA"),
    "CORR_RES": ("corrected_residual", "CORRECTED_DATA"),
}

SOL_TERMS_INDEX = {
    "G": 0,
    "B": 1,
    "DD": 2,
}


def check_config(config, name):
    """
    Optional function to check consistency of config, invoked before the pipeline runs.
    its purpose is to log warnings, or raise exceptions on bad errors.
    """
    # First let' check that we are not using transfer gains with meqtrees or not starting at the start with meqtrees
    if config["calibrate_with"].lower() == "meqtrees":
        if config["transfer_apply_gains"]["enable"]:
            raise caracal.ConfigurationError("Gains cannot be interpolated with MeqTrees, please switch to CubiCal. Exiting.")
        if int(config["start_iter"]) != 1:
            raise caracal.ConfigurationError("We cannot reapply MeqTrees calibration at a given step. Hence you will need to do a full selfcal loop.")
        if int(config["cal_cubical"]["chan_chunk"]) != -1:
            caracal.log.info("The channel chunk has no effect on MeqTrees.")
        if "Fslope" in config["calibrate"]["gain_matrix_type"]:
            caracal.log.info("Delay selfcal does not work with MeqTrees, please switch to Cubical. Exiting.")
    elif config["calibrate_with"].lower() == "quartical":
        if config["transfer_apply_gains"]["enable"]:
            raise caracal.ConfigurationError("transfer_apply_gains is not yet supported with QuartiCal, please switch to CubiCal. Exiting.")
        if int(config["start_iter"]) != 1:
            raise caracal.ConfigurationError("We cannot reapply QuartiCal calibration at a given step. Hence you will need to do a full selfcal loop.")
        if config["calibrate"]["enable"] and "PA_DATA" in config["calibrate"]["output_data"][: int(config["cal_niter"])]:
            raise caracal.ConfigurationError("output_data 'PA_DATA' is not yet supported with QuartiCal. Exiting.")
    else:
        if int(config["start_iter"]) != 1:
            raise caracal.ConfigurationError("We cannot reapply Cubical calibration at a given step. Hence you will need to do a full selfcal loop.")
    # First check we are actually running a calibrate
    if config["calibrate"]["enable"]:
        # Running with a model shorter than the output type is dengerous with 'CORR_RES'
        if "CORR_RES" in config["calibrate"]["output_data"] and len(config["calibrate"]["model"]) < config["cal_niter"]:
            raise caracal.ConfigurationError("You did not set a model to use for every iteration while using residuals. This is too dangerous for CARACal to execute.")

        # Make sure we are not using two_step with CubiCal or QuartiCal
        if config["calibrate_with"].lower() in ["cubical", "quartical"] and config["cal_meqtrees"]["two_step"]:
            raise caracal.ConfigurationError("Two_Step calibration is an experimental mode only available for meqtrees at the moment.")
        # Then let's check that the solutions are reasonable and fit in our time chunks
        #!!!!!! Remainder solutions are not checked to be a full solution block!!!!!!!!  # noqa: EXE001, EXE005
        #  we check there are enough solution
        if len(config["calibrate"]["gsols_timeslots"]) < int(config["cal_niter"]):
            amount_sols = len(config["calibrate"]["gsols_timeslots"])
        else:
            amount_sols = int(config["cal_niter"])
        #  we collect all time solutions
        solutions = config["calibrate"]["gsols_timeslots"][:amount_sols]
        # if we do Bjones we add those
        if config["cal_bjones"]:
            if len(config["calibrate"]["bsols_timeslots"]) < int(config["cal_niter"]):
                amount_sols = len(config["calibrate"]["bsols_timeslots"])
            else:
                amount_sols = int(config["cal_niter"])
            solutions.append(config["calibrate"]["bsols_timeslots"][:amount_sols])
        # Same for GA solutions
        if len(config["calibrate"]["gain_matrix_type"]) < int(config["cal_niter"]):
            amount_matrix = len(config["calibrate"]["gain_matrix_type"])
        else:
            amount_matrix = int(config["cal_niter"])
        if "GainDiag" in config["calibrate"]["gain_matrix_type"][:amount_matrix] or "Gain2x2" in config["calibrate"]["gain_matrix_type"][:amount_matrix]:
            if len(config["calibrate"]["gasols_timeslots"]) < int(config["cal_niter"]):
                amount_sols = len(config["calibrate"]["gasols_timeslots"])
            else:
                amount_sols = int(config["cal_niter"])
            for val in config["calibrate"]["gasols_timeslots"][:amount_sols]:
                if val >= 0:
                    solutions.append(val)
        # then we assign the timechunk
        if config["cal_timeslots_chunk"] == -1:
            if np.min(solutions) != 0.0:
                time_chunk = np.max(solutions)
            else:
                time_chunk = 0
        else:
            time_chunk = config["cal_timeslots_chunk"]
        # if time_chunk is not 0 all solutions should fit in there.
        # if it is 0 then it does not matter as we are not checking remainder intervals
        if time_chunk != 0:
            if 0.0 in solutions:
                caracal.log.error("You are using all timeslots in your solutions (i.e. 0) but have set cal_timeslots_chunk, please set it to 0 for using all timeslots.")
                caracal.log.error(f"Your timeslots chunk = {time_chunk}")
                caracal.log.error("Your timeslots solutions to be applied are {}".format(", ".join([str(x) for x in solutions])))
                raise caracal.ConfigurationError("Inconsistent selfcal chunking")
            sol_int_array = float(time_chunk) / np.array(solutions, dtype=float)
            for val in sol_int_array:
                if val != int(val):
                    caracal.log.error("Not all applied time solutions fit in the timeslot_chunk.")
                    caracal.log.error(f"Your timeslot chunk = {time_chunk}")
                    caracal.log.error("Your time solutions to be applied are {}".format(", ".join([str(x) for x in solutions])))
                    raise caracal.ConfigurationError("Inconsistent selfcal chunking")
        # Then we repeat for the channels, as these arrays do not have to be the same length
        # as the timeslots this can not be combined
        # This is not an option for meqtrees
        if config["calibrate_with"].lower() in ["cubical", "quartical"]:
            if len(config["calibrate"]["gsols_chan"]) < int(config["cal_niter"]):
                amount_sols = len(config["calibrate"]["gsols_chan"])
            else:
                amount_sols = int(config["cal_niter"])
            #  we collect all time solutions
            solutions = config["calibrate"]["gsols_chan"][:amount_sols]
            # if we do bjones we add those
            if config["cal_bjones"]:
                if len(config["calibrate"]["bsols_chan"]) < int(config["cal_niter"]):
                    amount_sols = len(config["calibrate"]["bsols_chan"])
                else:
                    amount_sols = int(config["cal_niter"])
                solutions.append(config["calibrate"]["bsols_chan"][:amount_sols])
            # Same for GA solutions
            if "GainDiag" in config["calibrate"]["gain_matrix_type"][:amount_matrix] or "Gain2x2" in config["calibrate"]["gain_matrix_type"][:amount_matrix]:
                if len(config["calibrate"]["gasols_chan"]) < int(config["cal_niter"]):
                    amount_sols = len(config["calibrate"]["gasols_chan"])
                else:
                    amount_sols = int(config["cal_niter"])
                for val in config["calibrate"]["gasols_chan"][:amount_sols]:
                    if val >= 0:
                        solutions.append(val)
            # then we assign the timechunk
            if config["cal_cubical"]["chan_chunk"] == -1:
                if np.min(solutions) != 0.0:
                    chan_chunk = max(solutions)
                else:
                    chan_chunk = 0
            else:
                chan_chunk = config["cal_cubical"]["chan_chunk"]
            # if chan_chunk is not 0 all solutions should fit in there.
            # if it is 0 then it does not matter as we are not checking remainder intervals
            if chan_chunk != 0:
                if 0.0 in solutions:
                    caracal.log.error("You are using all channels in your solutions (i.e. 0) but have set chan_chunk, please set it to 0 for using all channels.")
                    caracal.log.error(f"Your channel chunk = {chan_chunk} \n")
                    caracal.log.error("Your channel solutions to be applied are {}".format(", ".join([str(x) for x in solutions])))
                    raise caracal.ConfigurationError("Inconsistent selfcal chunking")
                sol_int_array = float(chan_chunk) / np.array(solutions, dtype=float)
                for val in sol_int_array:
                    if val != int(val):
                        caracal.log.error("Not all applied channel solutions fit in the chan_chunk.")
                        caracal.log.error(f"Your channel chunk = {chan_chunk} \n")
                        caracal.log.error("Your channel solutions to be applied are {}".format(", ".join([str(x) for x in solutions])))
                        raise caracal.ConfigurationError("Inconsistent selfcal chunking")
    # Check some imaging stuff
    if config["image"]["enable"] and config["img_maxuv_l"] > 0.0 and config["img_taper"] > 0.0:
        caracal.UserInputError("You are trying to image with a Gaussian taper as well as a Tukey taper. Please remove one. ")


def worker(pipeline, recipe, config):
    wname = pipeline.CURRENT_WORKER
    flags_before_worker = f"{pipeline.prefix:s}_{wname:s}_before"
    flags_after_worker = f"{pipeline.prefix:s}_{wname:s}_after"
    flag_main_ms = pipeline.enable_task(config, "calibrate") and config["cal_niter"] >= config["start_iter"]
    rewind_main_ms = config["rewind_flags"]["enable"] and (config["rewind_flags"]["mode"] == "reset_worker" or config["rewind_flags"]["version"] != "null")
    rewind_transf_ms = config["rewind_flags"]["enable"] and (config["rewind_flags"]["mode"] == "reset_worker" or config["rewind_flags"]["transfer_apply_gains_version"] != "null")
    spwid = str(config["spwid"])
    imgweight = config["img_weight"]
    robust = config["img_robust"]
    taper = config["img_taper"]
    maxuvl = config["img_maxuv_l"]
    transuvl = maxuvl * config["img_transuv_l"] / 100.0
    multiscale = config["img_multiscale"]
    multiscale_scales = config["img_multiscale_scales"]
    multiscale_bias = config["img_multiscale_bias"]
    nonegative = config["img_nonegative"]
    if taper == "":
        taper = None

    label = config["label_in"]
    cal_niter = config["cal_niter"]
    time_chunk = config["cal_timeslots_chunk"]
    # If user sets value that is not -1 use  that
    if len(config["calibrate"]["gain_matrix_type"]) < int(cal_niter):
        amount_matrix = len(config["calibrate"]["gain_matrix_type"])
    else:
        amount_matrix = int(cal_niter)
    if int(time_chunk) < 0 and pipeline.enable_task(config, "calibrate"):
        # We're always doing gains
        if len(config["calibrate"]["gsols_timeslots"]) < cal_niter:
            g_amount_sols = len(config["calibrate"]["gsols_timeslots"])
        else:
            g_amount_sols = cal_niter
        all_time_solution = config["calibrate"]["gsols_timeslots"][:g_amount_sols]
        # add the various sections
        if config["cal_bjones"]:
            if len(config["calibrate"]["bsols_timeslots"]) < cal_niter:
                b_amount_sols = len(config["calibrate"]["bsols_timeslots"])
            else:
                b_amount_sols = cal_niter
            all_time_solution.append(config["calibrate"]["bsols_timeslots"][:b_amount_sols])
        if "GainDiag" in config["calibrate"]["gain_matrix_type"][:amount_matrix] or "Gain2x2" in config["calibrate"]["gain_matrix_type"][:amount_matrix]:
            if len(config["calibrate"]["gasols_timeslots"]) < cal_niter:
                amount_sols = len(config["calibrate"]["gasols_timeslots"])
            else:
                amount_sols = int(cal_niter)
            for val in config["calibrate"]["gasols_timeslots"][:amount_sols]:
                if int(val) >= 0:
                    all_time_solution.append(val)
        if min(all_time_solution) == 0:
            time_chunk = 0
        else:
            time_chunk = max(all_time_solution)
    # And for the frequencies
    freq_chunk = config["cal_cubical"]["chan_chunk"]
    # If user sets value that is not -1 then use that
    if int(freq_chunk) < 0 and pipeline.enable_task(config, "calibrate"):
        # We're always doing gains
        if len(config["calibrate"]["gsols_chan"]) < cal_niter:
            g_amount_sols = len(config["calibrate"]["gsols_chan"])
        else:
            g_amount_sols = cal_niter
        all_freq_solution = config["calibrate"]["gsols_chan"][:g_amount_sols]
        # add the various sections
        if config["cal_bjones"]:
            if len(config["calibrate"]["bsols_chan"]) < cal_niter:
                b_amount_sols = len(config["calibrate"]["bsols_chan"])
            else:
                b_amount_sols = cal_niter
            all_freq_solution.append(config["calibrate"]["bsols_chan"][:b_amount_sols])
        if "GainDiag" in config["calibrate"]["gain_matrix_type"][:amount_matrix] or "Gain2x2" in config["calibrate"]["gain_matrix_type"][:amount_matrix]:
            if len(config["calibrate"]["gasols_chan"]) < cal_niter:
                amount_sols = len(config["calibrate"]["gasols_chan"])
            else:
                amount_sols = int(cal_niter)
            for val in config["calibrate"]["gasols_chan"][:amount_sols]:
                if int(val) >= 0:
                    all_freq_solution.append(val)
        if min(all_freq_solution) == 0:
            freq_chunk = 0
        else:
            freq_chunk = int(max(all_freq_solution))

    min_uvw = config["minuvw_m"]

    ncpu = config["ncpu"]
    if ncpu == 0:
        ncpu = psutil.cpu_count()
    else:
        ncpu = min(ncpu, psutil.cpu_count())
    nwlayers_factor = config["img_nwlayers_factor"]
    nrdeconvsubimg = ncpu if config["img_nrdeconvsubimg"] == 0 else config["img_nrdeconvsubimg"]
    if nrdeconvsubimg == 1:
        wscl_parallel_deconv = None
    else:
        wscl_parallel_deconv = int(np.ceil(config["img_npix"] / np.sqrt(nrdeconvsubimg)))

    mfsprefix = ["", "-MFS"][int(config["img_nchans"] > 1)]

    # label of MS where we transform selfcal gaintables
    label_tgain = config["transfer_apply_gains"]["transfer_to_label"]
    # label of MS where we interpolate and transform model column
    label_tmodel = config["transfer_model"]["transfer_to_label"]

    all_targets, all_msfile, ms_dict = pipeline.get_target_mss(label)

    i = 0
    for i, m in enumerate(all_msfile):
        # check whether all ms files to be used exist
        if not os.path.exists(os.path.join(pipeline.msdir, m)):
            raise OSError(f"MS file {m:s} does not exist. Please check that it is where it should be.")

        # Write/rewind flag versions only if flagging tasks are being
        # executed on these .MS files, or if the user asks to rewind flags
        if flag_main_ms or rewind_main_ms:
            available_flagversions = manflags.get_flags(pipeline, m)
            if rewind_main_ms:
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
                        manflags.conflict("rewind_too_little", pipeline, wname, m, config, flags_before_worker, flags_after_worker)
                    substep = f"version-{version:s}-ms{i:d}"
                    manflags.restore_cflags(pipeline, recipe, version, m, cab_name=substep)
                    if version != available_flagversions[-1]:
                        substep = f"delete-flag_versions-after-{version:s}-ms{i:d}"
                        manflags.delete_cflags(
                            pipeline,
                            recipe,
                            available_flagversions[available_flagversions.index(version) + 1],
                            m,
                            cab_name=substep,
                        )
                    if version != flags_before_worker:
                        substep = f"save-{flags_before_worker:s}-ms{i:d}"
                        manflags.add_cflags(
                            pipeline,
                            recipe,
                            flags_before_worker,
                            m,
                            cab_name=substep,
                            overwrite=config["overwrite_flagvers"],
                        )
                elif stop_if_missing:
                    manflags.conflict("rewind_to_non_existing", pipeline, wname, m, config, flags_before_worker, flags_after_worker)
                elif flag_main_ms:
                    substep = f"save-{flags_before_worker:s}-ms{i:d}"
                    manflags.add_cflags(
                        pipeline,
                        recipe,
                        flags_before_worker,
                        m,
                        cab_name=substep,
                        overwrite=config["overwrite_flagvers"],
                    )
            else:
                if flags_before_worker in available_flagversions and not config["overwrite_flagvers"]:
                    manflags.conflict("would_overwrite_bw", pipeline, wname, m, config, flags_before_worker, flags_after_worker)
                else:
                    substep = f"save-{flags_before_worker:s}-ms{i:d}"
                    manflags.add_cflags(
                        pipeline,
                        recipe,
                        flags_before_worker,
                        m,
                        cab_name=substep,
                        overwrite=config["overwrite_flagvers"],
                    )

    i += 1
    if pipeline.enable_task(config, "transfer_apply_gains"):
        t, all_msfile_tgain, ms_dict_tgain = pipeline.get_target_mss(label_tgain)

        for j, m in enumerate(all_msfile_tgain):
            # check whether all ms files to be used exist
            if not os.path.exists(os.path.join(pipeline.msdir, m)):
                raise OSError(f"MS file {m}, to transfer gains to, does not exist. Please check that it is where it should be.")
            # Check if a model subtraction has already been done
            with table(f"{pipeline.msdir:s}/{m:s}", readonly=False) as ms_table:
                try:
                    caracal.log.info(f"Transferring the gains to {m}")
                    nModelSub = 0
                    ms_table.putcolkeyword("CORRECTED_DATA", "modelSub", nModelSub)
                    caracal.log.info(f"Reseting the counter to {nModelSub}")
                except RuntimeError:
                    caracal.log.info(f"No previous model subtraction found in {m}")

            # Write/rewind flag versions
            available_flagversions = manflags.get_flags(pipeline, m)
            if rewind_transf_ms:
                if config["rewind_flags"]["mode"] == "reset_worker":
                    version = flags_before_worker
                    stop_if_missing = False
                elif config["rewind_flags"]["mode"] == "rewind_to_version":
                    version = config["rewind_flags"]["transfer_apply_gains_version"]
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
                            m,
                            config,
                            flags_before_worker,
                            flags_after_worker,
                            read_version="transfer_apply_gains_version",
                        )
                    substep = f"version_{version:s}_ms{i:d}"
                    manflags.restore_cflags(pipeline, recipe, version, m, cab_name=substep)
                    if version != available_flagversions[-1]:
                        substep = f"delete-flag_versions-after-{version:s}-ms{i:d}"
                        manflags.delete_cflags(
                            pipeline,
                            recipe,
                            available_flagversions[available_flagversions.index(version) + 1],
                            m,
                            cab_name=substep,
                        )
                    if version != flags_before_worker:
                        substep = f"save-{flags_before_worker:s}-ms{i + j:d}"
                        manflags.add_cflags(
                            pipeline,
                            recipe,
                            flags_before_worker,
                            m,
                            cab_name=substep,
                            overwrite=config["overwrite_flagvers"],
                        )
                elif stop_if_missing:
                    manflags.conflict(
                        "rewind_to_non_existing",
                        pipeline,
                        wname,
                        m,
                        config,
                        flags_before_worker,
                        flags_after_worker,
                        read_version="transfer_apply_gains_version",
                    )
                else:
                    substep = f"save-{flags_before_worker:s}-ms{i + j:d}"
                    manflags.add_cflags(
                        pipeline,
                        recipe,
                        flags_before_worker,
                        m,
                        cab_name=substep,
                        overwrite=config["overwrite_flagvers"],
                    )
            else:
                if flags_before_worker in available_flagversions and not config["overwrite_flagvers"]:
                    manflags.conflict(
                        "would_overwrite_bw",
                        pipeline,
                        wname,
                        m,
                        config,
                        flags_before_worker,
                        flags_after_worker,
                        read_version="transfer_apply_gains_version",
                    )
                else:
                    substep = f"save-{flags_before_worker:s}-ms{i + j:d}"
                    manflags.add_cflags(
                        pipeline,
                        recipe,
                        flags_before_worker,
                        m,
                        cab_name=substep,
                        overwrite=config["overwrite_flagvers"],
                    )

    if pipeline.enable_task(config, "transfer_model"):
        t, all_msfile_tmodel, ms_dict_tmodel = pipeline.get_target_mss(label_tmodel)  # noqa: RUF059
        for m in all_msfile_tmodel:  # check whether all ms files to be used exist
            if not os.path.exists(os.path.join(pipeline.msdir, m)):
                raise OSError(f"MS file {m}, to transfer model to, does not exist. Please check that it is where it should be.")

    prefix = pipeline.prefix

    def fake_image(trg, num, img_dir, mslist, field):
        key = "image"
        ncpu_img = config[key]["ncpu_img"] if config[key]["ncpu_img"] else ncpu
        absmem = config[key]["absmem"]
        step = f"image-field{trg:d}-iter{num:d}"

        fake_image_opts = {
            "msname": mslist,
            "column": config[key]["col"][0],
            "weight": imgweight if not imgweight == "briggs" else f"briggs {robust}",  # noqa: SIM201
            "nmiter": sdm.dismissable(config["img_nmiter"]),
            "npix": config["img_npix"],
            "padding": config["img_padding"],
            "scale": config["img_cell"],
            "prefix": f"{img_dir:s}/{prefix:s}_{field:s}_{num:d}",
            "niter": config["img_niter"],
            "gain": config["img_gain"],
            "mgain": config["img_mgain"],
            "pol": config["img_stokes"],
            "channelsout": config["img_nchans"],
            "joinchannels": config["img_joinchans"],
            "local-rms": False,
            "auto-mask": 6,
            "auto-threshold": config[key]["clean_cutoff"][0],
            "fitbeam": False,
            "parallel-deconvolution": sdm.dismissable(wscl_parallel_deconv),
            "nwlayers-factor": nwlayers_factor,
            "threads": ncpu_img,
            "absmem": absmem,
            "parallel-gridding": config[key]["nr_parallel_grid"],
            "use-wgridder": config[key]["use_wgridder"],
        }

        if config["img_specfit_nrcoeff"] > 0:
            fake_image_opts["fit-spectral-pol"] = config["img_specfit_nrcoeff"]
        if not config["img_mfs_weighting"]:
            fake_image_opts["nomfsweighting"] = True
        if maxuvl > 0.0:
            fake_image_opts.update({
                "maxuv-l": maxuvl,
                "taper-tukey": transuvl,
            })
        if float(taper) > 0.0:
            fake_image_opts.update({
                "taper-gaussian": taper,
            })
        if min_uvw > 0:
            fake_image_opts.update({"minuvw-m": min_uvw})

        if nonegative:
            fake_image_opts.update({"nonegative": nonegative})
        if multiscale:
            fake_image_opts.update({"multiscale": multiscale})
            if multiscale_scales:
                fake_image_opts.update({"multiscale-scales": list(map(int, multiscale_scales.split(",")))})
            if multiscale_bias:
                fake_image_opts.update({"multiscale-scale-bias": multiscale_bias})

        if len(config["img_channelrange"]) == 2:
            fake_image_opts.update({"channelrange": config["img_channelrange"]})

        recipe.add(
            "cab/wsclean",
            step,
            fake_image_opts,
            input=pipeline.input,
            output=pipeline.output,
            label=f"{step:s}:: Make image after first round of calibration",
        )

    def image(trg, num, img_dir, mslist, field):
        key = "image"

        ncpu_img = config[key]["ncpu_img"] if config[key]["ncpu_img"] else ncpu
        absmem = config[key]["absmem"]
        caracal.log.info("Number of threads used by WSClean for gridding:")
        caracal.log.info(ncpu_img)
        # If we have a two_step selfcal and Gaindiag we want to use  CORRECTED_DATA
        if config["calibrate_with"].lower() == "meqtrees" and config["cal_meqtrees"]["two_step"] and num > 1:
            if trace_matrix[-1] == "GainDiag":
                imcolumn = "CORRECTED_DATA"
            # If we do not have gaindiag but do have two step selfcal check against
            # stupidity and that we are actually ending with ampphase cal and written to a special phase column
            elif trace_matrix[-1] == "GainDiagPhase":
                imcolumn = "CORRECTED_DATA_PHASE"
            # If none of these apply then do our normal sefcal
            else:
                raise RuntimeError("Something has gone wrong in the two step processing")
        else:
            imcolumn = config[key]["col"][num - 1 if len(config[key]["col"]) >= num else -1]

        step = f"image-field{trg:d}-iter{num:d}"
        image_opts = {
            "msname": mslist,
            "column": imcolumn,
            "weight": imgweight if not imgweight == "briggs" else f"briggs {robust}",  # noqa: SIM201
            "nmiter": sdm.dismissable(config["img_nmiter"]),
            "npix": config["img_npix"],
            "padding": config["img_padding"],
            "scale": config["img_cell"],
            "prefix": f"{img_dir:s}/{prefix:s}_{field:s}_{num:d}",
            "niter": config["img_niter"],
            "gain": config["img_gain"],
            "mgain": config["img_mgain"],
            "pol": config["img_stokes"],
            "channelsout": config["img_nchans"],
            "joinchannels": config["img_joinchans"],
            "auto-threshold": config[key]["clean_cutoff"][num - 1 if len(config[key]["clean_cutoff"]) >= num else -1],
            "parallel-deconvolution": sdm.dismissable(wscl_parallel_deconv),
            "nwlayers-factor": nwlayers_factor,
            "threads": ncpu_img,
            "absmem": absmem,
            "parallel-gridding": config[key]["nr_parallel_grid"],
            "use-wgridder": config[key]["use_wgridder"],
        }
        if config["img_specfit_nrcoeff"] > 0:
            image_opts["fit-spectral-pol"] = config["img_specfit_nrcoeff"]
            if config["img_niter"] > 0:
                image_opts["savesourcelist"] = True
        if not config["img_mfs_weighting"]:
            image_opts["nomfsweighting"] = True
        if maxuvl > 0.0:
            image_opts.update({
                "maxuv-l": maxuvl,
                "taper-tukey": transuvl,
            })
        if float(taper) > 0.0:
            image_opts.update({
                "taper-gaussian": taper,
            })
        if min_uvw > 0:
            image_opts.update({"minuvw-m": min_uvw})

        if multiscale:
            image_opts.update({"multiscale": multiscale})
            if multiscale_scales:  # this does not include the auto setting of scales.
                image_opts.update({"multiscale-scales": list(map(int, multiscale_scales.split(",")))})
            if multiscale_bias:
                image_opts.update({"multiscale-scale-bias": multiscale_bias})
        if nonegative:
            image_opts.update({"nonegative": nonegative})

        if len(config["img_channelrange"]) == 2:
            image_opts.update({"channelrange": config["img_channelrange"]})

        mask_key = config[key]["cleanmask_method"][num - 1 if len(config[key]["cleanmask_method"]) >= num else -1]

        if mask_key == "wsclean":
            image_opts.update({
                "auto-mask": config[key]["cleanmask_thr"][num - 1 if len(config[key]["cleanmask_thr"]) >= num else -1],
                "local-rms": config[key]["cleanmask_localrms"][num - 1 if len(config[key]["cleanmask_localrms"]) >= num else -1],
            })
            if config[key]["cleanmask_localrms"][num - 1 if len(config[key]["cleanmask_localrms"]) >= num else -1]:
                image_opts.update({
                    "local-rms-window": config[key]["cleanmask_localrms_window"][num - 1 if len(config[key]["cleanmask_localrms_window"]) >= num else -1],
                })
        elif mask_key == "sofia":
            fits_mask = f"masking/{prefix:s}_{field:s}_{num:d}_clean_mask.fits"
            if not os.path.isfile(f"{pipeline.output:s}/{fits_mask:s}"):
                raise caracal.ConfigurationError(
                    f"SoFiA clean mask {pipeline.output:s}/{fits_mask:s} not found. Something must have gone wrong with the SoFiA run"
                    " (maybe the detection threshold was too high?). Please check the logs."
                )
            image_opts.update({
                "fitsmask": f"{fits_mask:s}:output",
                "local-rms": False,
            })
        elif mask_key == "breizorro":
            fits_mask = f"masking/{prefix:s}_{field:s}_{num:d}_clean_mask.fits"
            if not os.path.isfile(f"{pipeline.output:s}/{fits_mask:s}"):
                raise caracal.ConfigurationError(
                    f"Breizorro clean mask {pipeline.output:s}/{fits_mask:s} not found. Something must have gone wrong with the Breizorro run"
                    " (maybe the detection threshold was too high?). Please check the logs."
                )
            image_opts.update({
                "fitsmask": f"{fits_mask:s}:output",
                "local-rms": False,
            })
        else:
            fits_mask = f"masking/{mask_key:s}_{field:s}.fits"
            if not os.path.isfile(f"{pipeline.output:s}/{fits_mask:s}"):
                raise caracal.ConfigurationError(
                    f"Clean mask {pipeline.output:s}/{fits_mask:s} not found. Please make sure that you have given the correct mask label in cleanmask_method, and that the mask exists."  # noqa: E501
                )

            doProj = False

            preGridMask = f"{mask_key:s}_{field:s}.fits"

            postGridMask = preGridMask.replace(".fits", f"_{pipeline.prefix}_regrid.fits")

            msname_base = os.path.splitext(mslist[0])[0]

            t = f"{msname_base}-summary.json"

            with open(f"{pipeline.msdir}/{t}") as f:
                obsDict = json.load(f)

            raTarget = obsDict["FIELD"]["REFERENCE_DIR"][0][0][0] / np.pi * 180
            decTarget = obsDict["FIELD"]["REFERENCE_DIR"][0][0][1] / np.pi * 180

            with fits.open(f"{pipeline.masking}/{preGridMask}") as hdul:
                caracal.log.info("An input mask for cleaning is provided checking if regridding is needed")

                imgHeight = config["img_npix"]
                imgWidth = config["img_npix"]

                doProj = True if (hdul[0].header["NAXIS1"] != imgWidth) | (hdul[0].header["NAXIS2"] != imgHeight) else None
                if not doProj:
                    if (hdul[0].header["CRVAL1"] != raTarget) | (hdul[0].header["CRVAL2"] != decTarget):
                        doProj = True
                    doProj = None

            if doProj:
                """
                MAKE HDR FILE FOR REGRIDDING THE USER SUPPLIED MASK
                """
                caracal.log.info("Regridding the fitsmask for cleaning")

                caracal.log.info(f"Write header for new mask {postGridMask} to match the grid of the image")

                with open(f"{pipeline.masking}/tmp.hdr", "w") as file:
                    file.write("SIMPLE  =   T\n")
                    file.write("BITPIX  =   -64\n")
                    file.write("NAXIS   =   2\n")
                    file.write(f"NAXIS1  =   {imgWidth}\n")
                    file.write("CTYPE1  =   'RA---SIN'\n")
                    file.write(f"CRVAL1  =   {raTarget}\n")
                    file.write(f"CRPIX1  =   {imgWidth / 2}\n")
                    file.write("CDELT1  =   {}\n".format(-1 * config["img_cell"] / 3600.0))
                    file.write(f"NAXIS2  =   {imgHeight}\n")
                    file.write("CTYPE2  =   'DEC--SIN'\n")
                    file.write(f"CRVAL2  =   {decTarget}\n")
                    file.write(f"CRPIX2  =   {imgHeight / 2}\n")
                    file.write("CDELT2  =   {}\n".format(config["img_cell"] / 3600.0))
                    file.write("EXTEND  =   T\n")
                    file.write("EQUINOX =   2000.0\n")
                    file.write("SPECSYS =   TOPOCENT\n")
                    file.write("END\n")

                if os.path.exists(f"{pipeline.masking}/{postGridMask}"):
                    os.remove(f"{pipeline.masking}/{postGridMask}")

                with fits.open(f"{pipeline.masking}/{preGridMask}") as hdul:
                    if np.amax(hdul[0].data) > 1:
                        mask = np.where(hdul[0].data > 0)
                        hdul[0].data[mask] = 1
                        preGridMaskNew = preGridMask.replace(".fits", "_01.fits")
                        hdul.writeto(f"{pipeline.masking}/{preGridMaskNew}", overwrite=True)
                        preGridMask = preGridMaskNew

                caracal.log.info(f"Reprojecting mask {preGridMask} to match the grid of the image.")

                # REPROJECT user supplied mask
                step = f"reprojectMask-img-{trg}-field-{num}"
                recipe.add(
                    "cab/mProject",
                    step,
                    {
                        "in.fits": preGridMask,
                        "out.fits": postGridMask,
                        "hdr.template": "tmp.hdr",
                        "f": True,
                    },
                    input=pipeline.masking,
                    output=pipeline.masking,
                    label=f"{step:s}:: Reprojecting user input mask {preGridMask:s} to match the grid of the image",
                )

                recipe.run()
                recipe.jobs = []

                if not os.path.exists(f"{pipeline.masking}/{postGridMask}"):
                    raise OSError(f"The regridded mask {postGridMask} does not exist. The original mask likely has no overlap with the cube.")

                # convert floats of mask to integers
                with fits.open(f"{pipeline.masking}/{postGridMask}", mode="update") as hdul:
                    hdul[0].data = np.around(hdul[0].data.astype(np.float32)).astype(np.int16)
                    hdul.flush()

                # update fitsmask keyword of wsclean
                image_opts.update({
                    "fitsmask": "{0:s}/{1:s}:output".format(get_relative_path(pipeline.masking, pipeline), postGridMask.split("/")[-1]),  # noqa: UP030
                    "local-rms": False,
                })

        recipe.add(
            "cab/wsclean",
            step,
            image_opts,
            input=pipeline.input,
            output=pipeline.output,
            label=f"{step:s}:: Make wsclean image (selfcal iter {num})",
        )
        recipe.run()
        # Empty job que after execution
        recipe.jobs = []

    def sofia_mask(trg, num, img_dir, field):
        step = f"make-sofia_mask-field{trg:d}-iter{num:d}"
        key = "img_sofia_settings"

        if config["img_joinchans"]:
            imagename = f"{img_dir:s}/{prefix:s}_{field:s}_{num:d}-MFS-image.fits"
        else:
            imagename = f"{img_dir:s}/{prefix:s}_{field:s}_{num:d}-image.fits"

        outmask = pipeline.prefix + "_" + field + "_" + str(num + 1) + "_clean"
        outmaskName = outmask + "_mask.fits"

        sofia_opts = {
            "import.inFile": imagename,
            "steps.doFlag": True,
            "steps.doScaleNoise": config["image"]["cleanmask_localrms"][num if len(config["image"]["cleanmask_localrms"]) >= num + 1 else -1],
            "steps.doSCfind": True,
            "steps.doMerge": True,
            "steps.doReliability": False,
            "steps.doParameterise": False,
            "steps.doWriteMask": True,
            "steps.doMom0": False,
            "steps.doMom1": False,
            "steps.doWriteCat": True,
            "writeCat.writeASCII": False,
            "writeCat.basename": outmask,
            "writeCat.writeSQL": False,
            "writeCat.writeXML": False,
            "parameters.dilateMask": False,
            "parameters.fitBusyFunction": False,
            "parameters.optimiseMask": False,
            "SCfind.kernelUnit": "pixel",
            "SCfind.kernels": [[kk, kk, 0, "b"] for kk in config[key]["kernels"]],
            "SCfind.threshold": config["image"]["cleanmask_thr"][num if len(config["image"]["cleanmask_thr"]) >= num + 1 else -1],
            "SCfind.rmsMode": "mad",
            "SCfind.edgeMode": "constant",
            "SCfind.fluxRange": "all",
            "scaleNoise.statistic": "mad",
            "scaleNoise.method": "local",
            "scaleNoise.interpolation": "linear",
            "scaleNoise.windowSpatial": config["image"]["cleanmask_localrms_window"][num if len(config["image"]["cleanmask_localrms_window"]) >= num + 1 else -1],
            "scaleNoise.windowSpectral": 1,
            "scaleNoise.scaleX": True,
            "scaleNoise.scaleY": True,
            "scaleNoise.scaleZ": False,
            "scaleNoise.perSCkernel": config["image"]["cleanmask_localrms"][num if len(config["image"]["cleanmask_localrms"]) >= num + 1 else -1],
            # work-around for https://github.com/SoFiA-Admin/SoFiA/issues/172, to be replaced by "True"
            # once the next SoFiA version is in Stimela
            "merge.radiusX": 3,
            "merge.radiusY": 3,
            "merge.radiusZ": 1,
            "merge.minSizeX": 3,
            "merge.minSizeY": 3,
            "merge.minSizeZ": 1,
            "merge.positivity": config[key]["pospix"],
        }
        if config[key]["flag"]:
            flags_sof = config[key]["flagregion"]
            sofia_opts.update({"flag.regions": flags_sof})

        # check if inputmask is provided by input
        preGridMask = config[key]["inputmask"]
        postGridMask = preGridMask.replace(".fits", f"_{pipeline.prefix}_regrid.fits")

        if num == 0 and preGridMask:
            caracal.log.info(f"Inputmask {preGridMask} found in Cycle-0. Checking if regridding is needed, and proceed if true")

            doProj = False

            msname_base = os.path.splitext(mslist[0])[0]

            t = f"{msname_base}-summary.json"

            with open(f"{pipeline.msdir}/{t}") as f:
                obsDict = json.load(f)

            raTarget = obsDict["FIELD"]["REFERENCE_DIR"][0][0][0] / np.pi * 180
            decTarget = obsDict["FIELD"]["REFERENCE_DIR"][0][0][1] / np.pi * 180
            with fits.open(f"{pipeline.masking}/{preGridMask}") as hdul:
                imgHeight = config["img_npix"]
                imgWidth = config["img_npix"]

                doProj = True if (hdul[0].header["NAXIS1"] != imgWidth) | (hdul[0].header["NAXIS2"] != imgHeight) else None
                if not doProj:
                    doProj = True if (hdul[0].header["CRVAL1"] != raTarget) | (hdul[0].header["CRVAL2"] != decTarget) else None

            if doProj:
                # MAKE HDR FILE FOR REGRIDDING THE USER SUPPLIED MASK

                caracal.log.info(f"Regridding input {preGridMask} mask")
                caracal.log.info(f"Write header for new mask {postGridMask} to match the grid of the image")
                hduImage = fits.getheader(f"{pipeline.output}/{imagename}")

                with open(f"{pipeline.masking}/tmp.hdr", "w") as file:
                    file.write("SIMPLE  =   T\n")
                    file.write("BITPIX  =   -64\n")
                    file.write("NAXIS   =   {}\n".format(hduImage["NAXIS"]))
                    file.write("NAXIS1  =   {}\n".format(hduImage["NAXIS1"]))
                    file.write("CTYPE1  =   'RA---SIN'\n")
                    file.write("CRVAL1  =   {}\n".format(hduImage["CRVAL1"]))
                    file.write("CRPIX1  =   {}\n".format(hduImage["CRPIX1"]))
                    file.write("CDELT1  =   {}\n".format(hduImage["CDELT1"]))
                    file.write("NAXIS2  =   {}\n".format(hduImage["NAXIS2"]))
                    file.write("CTYPE2  =   'DEC--SIN'\n")
                    file.write("CRVAL2  =   {}\n".format(hduImage["CRVAL2"]))
                    file.write("CRPIX2  =   {}\n".format(hduImage["CRPIX2"]))
                    file.write("CDELT2  =   {}\n".format(hduImage["CDELT2"]))
                    file.write("EXTEND  =   T\n")
                    file.write("EQUINOX =   2000.0\n")
                    file.write("SPECSYS =   TOPOCENT\n")
                    file.write("END\n")

                if os.path.exists(f"{pipeline.masking}/{postGridMask}"):
                    os.remove(f"{pipeline.masking}/{postGridMask}")

                # turn mask into zeros and ones
                with fits.open(f"{pipeline.masking}/{preGridMask}") as hdul:
                    if np.amax(hdul[0].data) > 1:
                        mask = np.where(hdul[0].data > 0)
                        hdul[0].data[mask] = 1

                    preGridMaskNew = preGridMask.replace(".fits", "_01.fits")
                    hdul.writeto(f"{pipeline.masking}/{preGridMaskNew}", overwrite=True)

                caracal.log.info(f"Reprojecting mask {preGridMask} to match the grid of the image.")

                # REPROJECT user supplied mask
                step = f"reprojectMask-img-{trg}-field-{num}"
                recipe.add(
                    "cab/mProject",
                    step,
                    {
                        "in.fits": preGridMaskNew,
                        "out.fits": postGridMask,
                        "hdr.template": "tmp.hdr",
                        "f": True,
                    },
                    input=pipeline.masking,
                    output=pipeline.masking,
                    label=f"{step:s}:: Reprojecting user input mask {preGridMaskNew:s} to match the grid of the image",
                )

                recipe.run()
                recipe.jobs = []

                # turn nans of regridded mask into zeros
                datTmp = fits.getdata(f"{pipeline.masking}/{postGridMask}")
                headTmp = fits.getheader(f"{pipeline.masking}/{postGridMask}")

                idxNan = np.isnan(datTmp)
                datTmp[idxNan] = 0.0
                datNew = np.around(datTmp.astype(np.float32)).astype(np.int16)

                postGridMaskSof = preGridMask.replace(".fits", f"_{pipeline.prefix}_regridSof.fits")

                fits.writeto(f"{pipeline.masking}/{postGridMaskSof}", datNew, headTmp, overwrite=True)

        elif num > 0 and preGridMask:
            caracal.log.info("Cycle > 0 and user provided inputmask")

            caracal.log.info("Updating mask inputmask name for sofia run ")
            postGridMaskSof = preGridMask.replace(".fits", f"_{pipeline.prefix}_regridSof.fits")

            if os.path.exists(f"{pipeline.masking}/{postGridMaskSof}"):
                caracal.log.info(f"Regridded mask {postGridMaskSof}")
                sofia_opts.update({"import.maskFile": f"masking/{postGridMaskSof}"})
            else:
                caracal.log.info(f"User provided inputmask {preGridMask}")
                sofia_opts.update({"import.maskFile": f"masking/{preGridMask}"})

        recipe.add(
            "cab/sofia",
            step,
            sofia_opts,
            input=pipeline.output,
            output=pipeline.output + "/masking/",
            label=f"{step:s}:: Make SoFiA mask",
        )

        recipe.run()
        recipe.jobs = []

        if preGridMask:
            caracal.log.info(f"Adding user-supplied input mask onto SoFiA mask {postGridMaskSof}")

            datMask = fits.getdata(f"{pipeline.masking}/{outmaskName}")

            datHead = fits.getheader(f"{pipeline.masking}/{outmaskName}")
            datForn = fits.getdata(f"{pipeline.masking}/{postGridMaskSof}")
            caracal.log.info(postGridMaskSof)
            datForn = np.expand_dims(datForn, axis=0)
            datForn = np.expand_dims(datForn, axis=0)

            # turn nans of glued mask into zeros
            idxNan = np.isnan(datForn)
            datForn[idxNan] = 0
            caracal.log.info(np.nansum(datForn))

            datTot = np.add(datMask, datForn)
            caracal.log.info(np.nansum(datTot))

            indexMask = np.where(datTot > 0)
            datTot[indexMask] = 1

            fits.writeto(pipeline.output + "/masking/" + outmaskName, datTot, datHead, overwrite=True)

            caracal.log.info("Mask saved, ready for cleaning")

    def breizorro_mask(trg, num, img_dir, field):
        step = f"make-breizorro_mask-field{trg:d}-iter{num:d}"
        key = "img_breizorro_settings"

        if config["img_joinchans"]:
            imagename = f"{img_dir:s}/{prefix:s}_{field:s}_{num:d}-MFS-image.fits"
        else:
            imagename = f"{img_dir:s}/{prefix:s}_{field:s}_{num:d}-image.fits"

        outmask = pipeline.prefix + "_" + field + "_" + str(num + 1) + "_clean"
        outmaskName = outmask + "_mask.fits"

        breizorro_opts = {
            "restored-image": imagename,
            "outfile": outmaskName,
            "threshold": config["image"]["cleanmask_thr"][num if len(config["image"]["cleanmask_thr"]) >= num + 1 else -1],
            "boxsize": config[key]["boxsize"],
            "dilate": config[key]["dilate"],
            "fill-holes": config[key]["fill_holes"],
        }

        recipe.add(
            "cab/breizorro",
            step,
            breizorro_opts,
            input=pipeline.output,
            output=pipeline.output + "/masking/",
            label=f"{step:s}:: Make Breizorro",
        )

    def make_cube(num, img_dir, field, imtype="model"):
        im = f"{img_dir:s}/{prefix:s}_{field:s}_{num}-cube.fits:output"
        step = f"makecube-{num}"
        images = [f"{img_dir:s}/{prefix:s}_{field:s}_{num}-{i:04d}-{imtype:s}.fits:output" for i in range(config["img_nchans"])]
        recipe.add(
            "cab/fitstool",
            step,
            {
                "image": images,
                "output": im,
                "stack": True,
                "fits-axis": "FREQ",
            },
            input=pipeline.input,
            output=pipeline.output,
            label=f"{step:s}:: Make convolved model",
        )

        return im

    def extract_sources(trg, num, img_dir, field):
        key = "extract_sources"
        if config[key]["detection_image"]:
            step = f"detection_image-field{trg:d}-iter{num:d}"
            detection_image = f"{img_dir:s}/{prefix:s}-detection_image_{field:s}_{num:d}.fits:output"
            recipe.add(
                "cab/fitstool",
                step,
                {
                    "image": [f"{img_dir:s}/{prefix:s}_{field:s}_{num:d}{im:s}-{mfsprefix:s}.fits:output" for im in ("image", "residual")],
                    "output": detection_image,
                    "diff": True,
                    "force": True,
                },
                input=pipeline.input,
                output=pipeline.output,
                label=f"{step:s}:: Make convolved model",
            )
        else:
            detection_image = None

        sourcefinder = config[key]["sourcefinder"]
        if sourcefinder == "pybdsm" or sourcefinder == "pybdsf":
            spi_do = config[key]["spi"]
            if spi_do:
                im = make_cube(num, get_dir_path(pipeline.continuum, pipeline) + "/" + img_dir.split("/")[-1], field, "image")
                im = im.split("/")[-1]
            else:
                im = f"{prefix:s}_{field:s}_{num:d}{mfsprefix:s}-image.fits:output"

            if config[key]["breizorro_image"]["enable"]:
                step = "Breizorro_masked_image"
                outmask_image = im.replace("image.fits:output", "breiz-image.fits")
                recipe.add(
                    "cab/breizorro",
                    step,
                    {
                        "restored-image": im,
                        "outfile": f"{outmask_image}:output",
                        "threshold": config[key]["thr_pix"][num - 1 if len(config[key]["thr_pix"]) >= num else -1],
                        "sum-peak": config[key]["breizorro_image"]["sum_to_peak"],
                        "fill-holes": True,
                    },
                    input=pipeline.input,
                    output=pipeline.output + "/" + img_dir,
                    label=f"{step:s}:: Make Breizorro",
                )
                im = "{}:{}".format(outmask_image, "output")
                # In order to make sure that we actually find stuff in the images we execute the rec ipe here
                recipe.run()
                # Empty job que after execution
                recipe.jobs = []
                caracal.log.info(im)

            step = f"extract-field{trg:d}-iter{num:d}"
            calmodel = f"{prefix:s}_{field:s}_{num:d}-pybdsm"

            if detection_image:
                blank_limit = 1e-9
            else:
                blank_limit = None
            try:
                os.remove(f"{pipeline.output:s}/{img_dir:s}/{calmodel:s}.fits")
            except BaseException:  # noqa: BLE001
                caracal.log.info("No Previous fits log found.")
            try:
                os.remove(f"{pipeline.output:s}/{img_dir:s}/{calmodel:s}.lsm.html")
            except BaseException:  # noqa: BLE001
                caracal.log.info("No Previous lsm.html found.")
            recipe.add(
                "cab/pybdsm",
                step,
                {
                    "image": sdm.dismissable(im),
                    "thresh_pix": config[key]["thr_pix"][num - 1 if len(config[key]["thr_pix"]) >= num else -1],
                    "thresh_isl": config[key]["thr_isl"][num - 1 if len(config[key]["thr_isl"]) >= num else -1],
                    "outfile": f"{calmodel:s}.gaul:output",
                    "blank_limit": sdm.dismissable(blank_limit),
                    "adaptive_rms_box": config[key]["local_rms"],
                    "port2tigger": False,
                    "format": "ascii",
                    "multi_chan_beam": spi_do,
                    "spectralindex_do": spi_do,
                    "detection_image": sdm.dismissable(detection_image),
                    "ncores": ncpu,
                },
                input=pipeline.input,
                # Unfortuntaly need to do it this way for pybdsm
                output=pipeline.output + "/" + img_dir,
                label=f"{step:s}:: Extract sources",
            )
            # In order to make sure that we actually find stuff in the images we execute the rec ipe here
            recipe.run()
            # Empty job que after execution
            recipe.jobs = []
            # and then check the proper file is produced
            if not os.path.isfile(f"{pipeline.output:s}/{img_dir:s}/{calmodel:s}.gaul"):
                caracal.log.error("No model file is found after the PYBDSM run. This probably means no sources were found either due to a bad calibration or to stringent values. ")
                raise caracal.BadDataError("No model file found after the PyBDSM run")

            step = f"convert-field{trg:d}-iter{num:d}"
            recipe.add(
                "cab/tigger_convert",
                step,
                {
                    "input-skymodel": f"{img_dir:s}/{calmodel:s}.gaul:output",
                    "output-skymodel": f"{img_dir:s}/{calmodel:s}.lsm.html:output",
                    "type": "Gaul",
                    "output-type": "Tigger",
                },
                input=pipeline.input,
                output=pipeline.output,
                label=f"{step:s}:: Convert extracted sources to tigger model",
            )

    def combine_models(models, num, img_dir, field, enable=True):
        model_names = [
            "{0:s}/{1:s}_{2:s}_{3:s}-pybdsm.lsm.html:output".format(get_dir_path(f"{pipeline.continuum:s}/image_{int(m):d}", pipeline), prefix, field, m)  # noqa: UP030
            for m in models
        ]

        model_names_fits = [
            "{0:s}/{1:s}_{2:s}_{3:s}-pybdsm.fits".format(get_dir_path(f"{pipeline.continuum:s}/image_{int(m):d}", pipeline), prefix, field, m)  # noqa: UP030
            for m in models
        ]
        calmodel = f"{img_dir:s}/{prefix:s}_{num:d}-pybdsm-combined.lsm.html:output"

        if enable:
            step = "combine_models-" + "_".join(map(str, models))
            recipe.add(
                "cab/tigger_convert",
                step,
                {
                    "input-skymodel": model_names[0],
                    "append": model_names[1],
                    "output-skymodel": calmodel,
                    "rename": True,
                    "force": True,
                },
                input=pipeline.input,
                output=pipeline.output,
                label=f"{step:s}:: Combined models",
            )

        return calmodel, model_names_fits

    def calibrate_meqtrees(trg, num, prod_path, img_dir, mslist, field):
        key = "calibrate"
        global reset_cal, trace_SN, trace_matrix  # noqa: PLW0602

        # force to calibrate with model data column if specified by user

        # If the mode is pybdsm_vis then we want to add the clean component model only at the last step,
        # which is anyway achieved by the **above** statement; no need to further specify vismodel.

        if config["cal_model_mode"] == "pybdsm_vis":
            if num == cal_niter:
                vismodel = True
            else:
                vismodel = False

            if len(config[key]["model"]) >= num:
                model = config[key]["model"][num - 1]
            else:
                model = str(num)

            modelcolumn = "MODEL_DATA"
            if isinstance(model, str) and len(model.split("+")) > 1:
                mm = model.split("+")
                calmodel, fits_model = combine_models(mm, num, img_dir, field, enable=False if pipeline.enable_task(config, "aimfast") else True)  # noqa: SIM211
            else:
                model = int(model)
                calmodel = f"{img_dir:s}/{prefix:s}_{field:s}_{model:d}-pybdsm.lsm.html:output"
                fits_model = f"{img_dir:s}/{prefix:s}_{field:s}_{model:d}-pybdsm.fits"
        # If the mode is pybdsm_only, don't use any clean components. So, the same as above, but with
        # vismodel =False
        elif config["cal_model_mode"] == "pybdsm_only":
            vismodel = False
            if len(config[key]["model"]) >= num:
                model = config[key]["model"][num - 1]
            else:
                model = str(num)

            if isinstance(model, str) and len(model.split("+")) > 1:
                mm = model.split("+")
                calmodel, fits_model = combine_models(mm, num, img_dir, field, enable=False if pipeline.enable_task(config, "aimfast") else True)  # noqa: RUF059, SIM211
            else:
                model = int(model)
                calmodel = f"{img_dir:s}/{prefix:s}_{field:s}_{model:d}-pybdsm.lsm.html:output"

            modelcolumn = ""
        # If the mode is vis_only, then there is need for an empty sky model (since meqtrees needs one).
        # In this case, vis_model is always true, the model_column is always MODEL_DATA.
        elif config["cal_model_mode"] == "vis_only":
            vismodel = True
            modelcolumn = "MODEL_DATA"
            calmodel = f"{prefix:s}_{num:d}-nullmodel.txt"
            with open(os.path.join(pipeline.output, img_dir, calmodel), "w") as stdw:
                stdw.write("#format: ra_d dec_d i\n")
                stdw.write("0.0 -30.0 1e-99")
        # Let's see the matrix type we are dealing with
        if not config["cal_meqtrees"]["two_step"]:
            matrix_type = config[key]["gain_matrix_type"][num - 1 if len(config[key]["gain_matrix_type"]) >= num else -1]
        # If we have a two_step selfcal and Gaindiag we want to use
        # CORRECTED_DATA_PHASE as input and write to CORRECTED_DATA

        outcolumn = "CORRECTED_DATA"
        incolumn = "DATA"

        for i, msname in enumerate(mslist):
            # Let's see the matrix type we are dealing with

            gsols_ = [
                config[key]["gsols_timeslots"][num - 1 if num <= len(config[key]["gsols_timeslots"]) else -1],
                config[key]["gsols_chan"][num - 1 if num <= len(config[key]["gsols_chan"]) else -1],
            ]
            # If we have a two_step selfcal  we will calculate the intervals
            matrix_type = config[key]["gain_matrix_type"][num - 1 if len(config[key]["gain_matrix_type"]) >= num else -1]
            if config["cal_meqtrees"]["two_step"] and pipeline.enable_task(config, "aimfast"):
                if num == 1:
                    matrix_type = "GainDiagPhase"
                    SN = 3
                else:
                    matrix_type = trace_matrix[num - 2]
                    SN = trace_SN[num - 2]
                fidelity_data = get_aimfast_data()
                obs_data = get_obs_data(msname)
                int_time = obs_data["EXPOSURE"]
                tot_time = 0.0

                for scan_key in obs_data["SCAN"]["0"]:
                    tot_time += obs_data["SCAN"]["0"][scan_key]
                no_ant = len(obs_data["ANT"]["DISH_DIAMETER"])
                DR = fidelity_data[f"{prefix}_{field}_{num}-residual"][f"{prefix}_{field}_{num}-model"]["DR"]
                Noise = fidelity_data[f"{prefix}_{field}_{num}-residual"]["STDDev"]
                flux = DR * Noise
                solvetime = int(Noise**2 * SN**2 * tot_time * no_ant / (flux**2 * 2.0) / int_time)

                if num > 1:
                    DR = fidelity_data[f"{prefix}_{field}_{num - 1}-residual"][f"{prefix}_{field}_{num - 1}-model"]["DR"]
                    flux = DR * Noise
                    prev_solvetime = int(Noise**2 * SN**2 * tot_time * no_ant / (flux**2 * 2.0) / int_time)
                else:
                    prev_solvetime = solvetime + 1

                if (solvetime >= prev_solvetime or reset_cal == 1) and matrix_type == "GainDiagPhase":
                    matrix_type = "GainDiag"
                    SN = 8
                    solvetime = int(Noise**2 * SN**2 * tot_time * no_ant / (flux**2 * 2.0) / int_time)
                    gsols_[0] = int(solvetime / num)
                elif solvetime >= prev_solvetime and matrix_type == "GainDiag":
                    gsols_[0] = int(prev_solvetime / num - 1)
                    reset_cal = 2
                else:
                    gsols_[0] = int(solvetime / num)
                if matrix_type == "GainDiagPhase":
                    minsolvetime = int(30.0 / int_time)
                else:
                    minsolvetime = int(30.0 * 60.0 / int_time)
                if minsolvetime > gsols_[0]:
                    gsols_[0] = minsolvetime
                    if matrix_type == "GainDiag":
                        reset_cal = 2
                trace_SN.append(SN)
                trace_matrix.append(matrix_type)
                if matrix_type == "GainDiagPhase" and config["cal_meqtrees"]["two_step"]:
                    outcolumn = "CORRECTED_DATA_PHASE"
                    incolumn = "DATA"
                elif config["cal_meqtrees"]["two_step"]:
                    outcolumn = "CORRECTED_DATA"
                    incolumn = "CORRECTED_DATA_PHASE"

            elif config["cal_meqtrees"]["two_step"]:
                # This mode is actually not accesible for now as aimfast is swithed on automatically
                gasols_ = [
                    config[key]["gasols_timeslots"][num - 1 if num <= len(config[key]["gasols_timeslots"]) else -1],
                    config[key]["gasols_chan"][num - 1 if num <= len(config[key]["gasols_chan"]) else -1],
                ]
                if gasols_[0] == -1:
                    outcolumn = "CORRECTED_DATA_PHASE"
                    incolumn = "DATA"
                else:
                    outcolumn = "CORRECTED_DATA"
                    incolumn = "CORRECTED_DATA_PHASE"
                    matrix_type = "GainDiag"
                    gsols_ = gasols_

            bsols_ = [
                config[key]["bsols_timeslots"][num - 1 if num <= len(config[key]["bsols_timeslots"]) else -1],
                config[key]["bsols_chan"][num - 1 if num <= len(config[key]["bsols_chan"]) else -1],
            ]
            step = f"calibrate-field{trg:d}-iter{num:d}-ms{i:d}"
            outdata = config[key]["output_data"][num - 1 if len(config[key]["output_data"]) >= num else -1]
            if outdata == "CORRECTED_DATA":
                outdata = "CORR_DATA"
            model_cal = calmodel.split("/")[-1]
            model_cal = model_cal.split(":output")[0]
            inp_dir = pipeline.output + "/" + img_dir + "/"
            op_dir = pipeline.continuum + "/selfcal_products/"
            msbase = os.path.splitext(msname)[0]
            # Check if a model subtraction has already been done
            with table(f"{pipeline.msdir:s}/{msname:s}", readonly=False) as ms_table:
                try:
                    caracal.log.info(f"Re-doing the calibration on {msname}")
                    nModelSub = 0
                    ms_table.putcolkeyword("CORRECTED_DATA", "modelSub", nModelSub)
                    caracal.log.info(f"Reseting the counter to {nModelSub}")
                except RuntimeError:
                    caracal.log.info(f"No subtraction found in {msname}")
            recipe.add(
                "cab/calibrator",
                step,
                {
                    "skymodel": model_cal,
                    "add-vis-model": vismodel,
                    "model-column": modelcolumn,
                    "msname": msname,
                    "threads": ncpu,
                    "column": incolumn,
                    "output-data": outdata,
                    "output-column": outcolumn,
                    "prefix": f"{prefix:s}_{msbase:s}_{num:d}_meqtrees",
                    "label": f"cal{num:d}",
                    "read-flags-from-ms": True,
                    "read-flagsets": "-stefcal",
                    "write-flagset": "stefcal",
                    "write-flagset-policy": "replace",
                    "Gjones": True,
                    "Gjones-solution-intervals": sdm.dismissable(gsols_ or None),
                    "Gjones-matrix-type": matrix_type,
                    "Gjones-ampl-clipping": True,
                    "Gjones-ampl-clipping-low": config["cal_gain_cliplow"],
                    "Gjones-ampl-clipping-high": config["cal_gain_cliphigh"],
                    "Bjones": config["cal_bjones"],
                    "Bjones-solution-intervals": sdm.dismissable(bsols_ or None),
                    "Bjones-ampl-clipping": config["cal_bjones"],
                    "Bjones-ampl-clipping-low": config["cal_gain_cliplow"],
                    "Bjones-ampl-clipping-high": config["cal_gain_cliphigh"],
                    "make-plots": False,
                    "tile-size": time_chunk,
                },
                input=inp_dir,
                output=op_dir,
                label=f"{step:s}:: Calibrate step {num:d} ms={msname:s}",
            )

    def get_cal_model(num, img_dir, field):
        """Model specification shared by CubiCal (model-list) and QuartiCal (input_model.recipe)."""
        key = "calibrate"
        modellist = []
        # if model is unset for this iteration then just run with the model
        if len(config[key]["model"]) >= num:
            model = config[key]["model"][num - 1]
        else:
            model = str(num)
        # Defines the pybdsf models (and fitsmodels for some weird reasons)
        # If the model string contains a +, then combine the appropriate models
        if isinstance(model, str) and len(model.split("+")) > 1:
            mm = model.split("+")
            calmodel, _ = combine_models(mm, num, img_dir, field)
        # If it doesn't then don't combine.
        else:
            model = int(model)
            calmodel = f"{img_dir:s}/{prefix:s}_{field:s}_{model:d}-pybdsm.lsm.html:output"
        # In pybdsm_vis mode, add the calmodel (pybdsf) and the MODEL_DATA.
        if config["cal_model_mode"] == "pybdsm_vis":
            if num == cal_niter:
                cmodel = calmodel.split(":output")[0]
                modellist = spf("MODEL_DATA+" + "{}/" + cmodel, "output")

                # modellist = [calmodel, 'MODEL_DATA']
            # otherwise, just calmodel (pybdsf)
            else:
                # modellist = [calmodel]
                cmodel = calmodel.split(":output")[0]
                modellist = spf("{}/" + cmodel, "output")
            # This is incorrect and will result in the lsm being used in the first direction
            # and the model_data in the others. They need to be added as + however
            # that messes up the output identifier structure
        if config["cal_model_mode"] == "pybdsm_only":
            cmodel = calmodel.split(":output")[0]
            modellist = spf("{}/" + cmodel, "output")
        if config["cal_model_mode"] == "vis_only":
            modellist = spf("MODEL_DATA")
        return modellist

    def calibrate_cubical(trg, num, prod_path, img_dir, mslist, field):
        key = "calibrate"

        modellist = get_cal_model(num, img_dir, field)
        matrix_type = config[key]["gain_matrix_type"][num - 1 if len(config[key]["gain_matrix_type"]) >= num else -1]

        if matrix_type == "Gain2x2":
            take_diag_terms = False
        else:
            take_diag_terms = True
        # set the update type correctly
        if matrix_type == "GainDiagPhase":
            gupdate = "phase-diag"
        elif matrix_type == "GainDiagAmp":
            gupdate = "amp-diag"
        elif matrix_type == "GainDiag":
            gupdate = "diag"
        elif matrix_type == "Gain2x2":
            gupdate = "full"
        elif matrix_type == "Fslope":
            gupdate = "phase-diag"

        else:
            raise ValueError(f"{matrix_type} is not a viable matrix_type")

        jones_chain = "G"
        gsols_ = [
            config[key]["gsols_timeslots"][num - 1 if num <= len(config[key]["gsols_timeslots"]) else -1],
            config[key]["gsols_chan"][num - 1 if num <= len(config[key]["gsols_chan"]) else -1],
        ]
        bsols_ = [
            config[key]["bsols_timeslots"][num - 1 if num <= len(config[key]["bsols_timeslots"]) else -1],
            config[key]["bsols_chan"][num - 1 if num <= len(config[key]["bsols_chan"]) else -1],
        ]
        gasols_ = [
            config[key]["gasols_timeslots"][num - 1 if num <= len(config[key]["gasols_timeslots"]) else -1],
            config[key]["gasols_chan"][num - 1 if num <= len(config[key]["gasols_chan"]) else -1],
        ]
        if config["cal_bjones"]:
            jones_chain += ",B"
            bupdate = gupdate

        second_matrix_invoked = False
        # If we are doing a calibration of phases and amplitudes on different timescale G is always phase
        # This cannot be combined with the earlier statement as bupdate needs to be equal to the original matrix
        # first check if we are doing amplitude and phase
        if matrix_type == "GainDiag" or matrix_type == "Gain2x2":  # noqa: SIM102
            # Then check whether the scales different
            if (gasols_[0] != -1 and gasols_[0] != gsols_[0]) or (gasols_[1] != -1 and gasols_[1] != gsols_[1]):
                gupdate = "phase-diag"
                jones_chain += ",DD"
                second_matrix_invoked = True
                if gasols_[0] == -1:
                    gasols_[0] = gsols_[0]
                if gasols_[1] == -1:
                    gasols_[1] = gsols_[1]
        # If we are using more than one matrix we need to set the matrix type to Gain2x2
        if len(jones_chain.split(",")) > 1:
            matrix_type = "Gain2x2"
        # Need to ad the solution term iterations
        solterm_niter = config["cal_cubical"]["solterm_niter"]
        sol_terms_add = []
        for term in jones_chain.split(","):
            sol_terms_add.append(str(solterm_niter[SOL_TERMS_INDEX[term]]))
        flags = "-cubical"

        for msname in mslist:
            # Due to a bug in cubical full polarization datasets are not compliant with sel-diag: True
            # Hence this temporary fix.
            corrs = pipeline.get_msinfo(msname)["CORR"]["CORR_TYPE"]
            if len(corrs) > 2:
                take_diag_terms = False
            # End temp fix
            step = f"calibrate-cubical-field{trg:d}-iter{num:d}"
            if gupdate == "phase-diag" and matrix_type == "Fslope":
                g_table_name = f"{get_dir_path(prod_path, pipeline):s}/{prefix:s}-g-delay-gains-{num:d}-{os.path.splitext(msname)[0]:s}.parmdb:output"
            elif gupdate == "phase-diag":
                g_table_name = f"{get_dir_path(prod_path, pipeline):s}/{prefix:s}-g-phase-gains-{num:d}-{os.path.splitext(msname)[0]:s}.parmdb:output"
            elif gupdate == "amp-diag":
                g_table_name = f"{get_dir_path(prod_path, pipeline):s}/{prefix:s}-g-amp-gains-{num:d}-{os.path.splitext(msname)[0]:s}.parmdb:output"
            elif gupdate == "diag":
                g_table_name = f"{get_dir_path(prod_path, pipeline):s}/{prefix:s}-g-amp-phase-diag-gains-{num:d}-{os.path.splitext(msname)[0]:s}.parmdb:output"
            elif gupdate == "full":
                g_table_name = f"{get_dir_path(prod_path, pipeline):s}/{prefix:s}-g-amp-phase-full-gains-{num:d}-{os.path.splitext(msname)[0]:s}.parmdb:output"
            else:
                raise RuntimeError("Something has corrupted the selfcal run")
            msbase = os.path.splitext(msname)[0]
            # Check if a model subtraction has already been done
            with table(f"{pipeline.msdir:s}/{msname:s}", readonly=False) as ms_table:
                try:
                    caracal.log.info(f"Re-doing the calibration on {msname}")
                    nModelSub = 0
                    ms_table.putcolkeyword("CORRECTED_DATA", "modelSub", nModelSub)
                    caracal.log.info(f"Reseting the counter to {nModelSub}")
                except RuntimeError:
                    caracal.log.info(f"No subtraction found in {msname}")
            cubical_opts = {
                "data-ms": msname,
                "data-column": "DATA",
                "model-list": modellist if config[key]["output_data"][num - 1 if len(config[key]["output_data"]) >= num else -1] not in ["PA_DATA"] else "",
                "model-pa-rotate": config["cal_cubical"]["model_pa_rotate"],
                "sel-ddid": sdm.dismissable(spwid),
                "dist-ncpu": ncpu,
                "log-memory": True,
                "sol-jones": jones_chain,
                "sol-term-iters": ",".join(sol_terms_add),
                "sel-diag": take_diag_terms,
                "out-name": f"{get_dir_path(prod_path, pipeline):s}/{prefix:s}_{msbase:s}_{num:d}_cubical",
                "out-mode": CUBICAL_OUT[config[key]["output_data"][num - 1 if len(config[key]["output_data"]) >= num else -1]],
                "out-plots": True,
                "out-derotate": config["cal_cubical"]["out_derotate"],
                "dist-max-chunks": config["cal_cubical"]["dist_max_chunks"],
                "out-casa-gaintables": False,
                "weight-column": config["cal_cubical"]["weight_col"],
                "montblanc-dtype": "float",
                "bbc-save-to": f"{get_dir_path(prod_path, pipeline):s}/bbc-gains-{num:d}-{msbase:s}.parmdb:output",
                "g-solvable": True if config[key]["output_data"][num - 1 if len(config[key]["output_data"]) >= num else -1] not in ["PA_DATA"] else False,  # noqa: SIM210
                "g-type": CUBICAL_MT[matrix_type],
                "g-update-type": gupdate,
                "g-time-int": int(gsols_[0]),
                "g-freq-int": int(gsols_[1]),
                "out-overwrite": config["cal_cubical"]["overwrite"],
                "g-save-to": g_table_name,
                "g-clip-low": config["cal_gain_cliplow"],
                "g-clip-high": config["cal_gain_cliphigh"],
                "g-max-prior-error": config["cal_cubical"]["max_prior_error"],
                "g-max-post-error": config["cal_cubical"]["max_post_error"],
                "madmax-enable": config["cal_cubical"]["flag_madmax"],
                "madmax-plot": True if (config["cal_cubical"]["flag_madmax"]) else False,  # noqa: SIM210
                "madmax-threshold": config["cal_cubical"]["madmax_flag_thr"],
                "madmax-estimate": "corr",
                "log-boring": True,
                "dd-dd-term": False,
                "model-ddes": "never",
            }
            if config["cal_cubical"]["model_feed_rotate"]:
                (cubical_opts.update({"model-feed-rotate": config["cal_cubical"]["model_feed_rotate"]}),)
            if min_uvw > 0:
                cubical_opts.update({"sol-min-bl": min_uvw})
            if flags != "":
                cubical_opts.update({
                    "flags-apply": flags,
                })
            if second_matrix_invoked:
                cubical_opts.update({
                    "dd-update-type": "amp-diag",
                    "dd-solvable": True,
                    "dd-type": CUBICAL_MT[matrix_type],
                    "dd-time-int": int(gasols_[0]),
                    "dd-freq-int": int(gasols_[1]),
                    "dd-save-to": f"{get_dir_path(prod_path, pipeline):s}/{prefix:s}-g-amp-gains-{num:d}-{os.path.splitext(msname)[0]:s}.parmdb:output",
                    "dd-clip-low": config["cal_gain_cliplow"],
                    "dd-clip-high": config["cal_gain_cliphigh"],
                    "dd-max-prior-error": config["cal_cubical"]["max_prior_error"],
                    "dd-max-post-error": config["cal_cubical"]["max_post_error"],
                })
            if config["cal_bjones"]:
                if bupdate == "phase-diag":
                    b_table_name = f"{get_dir_path(prod_path, pipeline):s}/{prefix:s}-b-phase-gains-{num:d}-{os.path.splitext(msname)[0]:s}.parmdb:output"
                elif bupdate == "amp-diag":
                    b_table_name = f"{get_dir_path(prod_path, pipeline):s}/{prefix:s}-b-amp-gains-{num:d}-{os.path.splitext(msname)[0]:s}.parmdb:output"
                elif bupdate == "diag":
                    b_table_name = f"{get_dir_path(prod_path, pipeline):s}/{prefix:s}-b-amp-phase-diag-gains-{num:d}-{os.path.splitext(msname)[0]:s}.parmdb:output"
                elif bupdate == "full":
                    b_table_name = f"{get_dir_path(prod_path, pipeline):s}/{prefix:s}-b-amp-phase-full-gains-{num:d}-{os.path.splitext(msname)[0]:s}.parmdb:output"
                else:
                    raise RuntimeError("Something has corrupted the selfcal run")
                cubical_opts.update({
                    "b-update-type": bupdate,
                    "b-solvable": True,
                    "b-time-int": int(bsols_[0]),
                    "b-freq-int": int(bsols_[1]),
                    "b-type": CUBICAL_MT[matrix_type],
                    "b-clip-low": config["cal_gain_cliplow"],
                    "b-save-to": b_table_name,
                    "b-clip-high": config["cal_gain_cliphigh"],
                    "b-max-prior-error": config["cal_cubical"]["max_prior_error"],
                    "b-max-post-error": config["cal_cubical"]["max_post_error"],
                })
            # Time chunk and freq chunk have been checked and approved before so they are what they are
            cubical_opts.update({
                "data-time-chunk": time_chunk,
                "data-freq-chunk": freq_chunk,
            })
            recipe.add(
                "cab/cubical",
                step,
                cubical_opts,
                input=pipeline.input,
                output=pipeline.output,
                shared_memory=config["cal_cubical"]["shared_mem"],
                label=f"{step:s}:: Calibrate step {num:d} ms={msname:s}",
            )

    def calibrate_quartical(trg, num, prod_path, img_dir, mslist, field):
        """Self-calibrate with QuartiCal (experimental). Mirrors calibrate_cubical's choice of terms and intervals."""
        key = "calibrate"

        def per_iter(name):
            vals = config[key][name]
            return vals[num - 1 if num <= len(vals) else -1]

        modellist = get_cal_model(num, img_dir, field)
        matrix_type = per_iter("gain_matrix_type")
        if matrix_type not in QUARTICAL_MT:
            raise ValueError(f"{matrix_type} is not a viable matrix_type")
        output_data = per_iter("output_data")
        if output_data not in QUARTICAL_OUT:
            raise caracal.ConfigurationError(f"output_data '{output_data}' is not supported with QuartiCal.")
        product, out_column = QUARTICAL_OUT[output_data]

        gsols_ = [per_iter("gsols_timeslots"), per_iter("gsols_chan")]
        bsols_ = [per_iter("bsols_timeslots"), per_iter("bsols_chan")]
        gasols_ = [per_iter("gasols_timeslots"), per_iter("gasols_chan")]

        # terms: (name, QuartiCal type, [time_int, freq_int])
        gtype = QUARTICAL_MT[matrix_type]
        terms = [["G", gtype, gsols_]]
        if config["cal_bjones"]:
            # As for CubiCal, B takes the original matrix type
            terms.append(["B", gtype, bsols_])
        # Amplitude and phase on different scales: G becomes phase-only and a
        # separate amplitude term GA is solved (CubiCal's DD term).
        if matrix_type in ["GainDiag", "Gain2x2"]:  # noqa: SIM102
            if (gasols_[0] != -1 and gasols_[0] != gsols_[0]) or (gasols_[1] != -1 and gasols_[1] != gsols_[1]):
                terms[0][1] = "phase"
                if gasols_[0] == -1:
                    gasols_[0] = gsols_[0]
                if gasols_[1] == -1:
                    gasols_[1] = gsols_[1]
                # GUESS: CubiCal solves this term as amp-diag; QuartiCal's amplitude type is its counterpart.
                terms.append(["GA", "amplitude", gasols_])

        solterm_niter = config["cal_quartical"]["solterm_niter"]
        term_index = {"G": 0, "B": 1, "GA": 2}
        dask_threads = config["cal_quartical"]["dask_threads"] or ncpu

        for msname in mslist:
            step = f"calibrate-quartical-field{trg:d}-iter{num:d}"
            msbase = os.path.splitext(msname)[0]
            # Reset the model-subtraction counter, as for CubiCal
            with table(f"{pipeline.msdir:s}/{msname:s}", readonly=False) as ms_table:
                try:
                    caracal.log.info(f"Re-doing the calibration on {msname}")
                    ms_table.putcolkeyword("CORRECTED_DATA", "modelSub", 0)
                except RuntimeError:
                    caracal.log.info(f"No subtraction found in {msname}")
            out_base = f"{get_dir_path(prod_path, pipeline):s}/{prefix:s}_{msbase:s}_{num:d}_quartical"
            quartical_opts = {
                "input_ms.path": msname,
                "input_ms.data_column": "DATA",
                "input_ms.select_ddids": [int(spwid)],
                # Time and freq chunks were checked before, as for CubiCal
                "input_ms.time_chunk": str(int(time_chunk)),
                "input_ms.freq_chunk": str(int(freq_chunk)),
                "input_model.recipe": modellist,
                "input_model.apply_p_jones": config["cal_quartical"]["apply_p_jones"],
                "output.gain_directory": f"{out_base:s}.qc",
                "output.log_directory": f"{out_base:s}.logs",
                "output.overwrite": config["cal_quartical"]["overwrite"],
                "output.products": [product],
                "output.columns": [out_column],
                "output.flags": config["cal_quartical"]["write_flags"],
                "output.apply_p_jones_inv": config["cal_quartical"]["apply_p_jones_inv"],
                "mad_flags.enable": config["cal_quartical"]["flag_mad"],
                "solver.terms": [t[0] for t in terms],
                "solver.iter_recipe": [int(solterm_niter[term_index[t[0]]]) for t in terms],
                "solver.robust": config["cal_quartical"]["robust"],
                "solver.threads": config["cal_quartical"]["solver_threads"],
                "solver.reference_antenna": config["cal_quartical"]["reference_antenna"],
                "dask.threads": dask_threads,
            }
            if config["cal_quartical"]["sigma_col"]:
                quartical_opts["input_ms.sigma_column"] = config["cal_quartical"]["sigma_col"]
            else:
                quartical_opts["input_ms.weight_column"] = config["cal_quartical"]["weight_col"]
            if config["cal_quartical"]["flag_mad"]:
                quartical_opts.update({
                    "mad_flags.threshold_bl": config["cal_quartical"]["mad_threshold_bl"],
                    "mad_flags.threshold_global": config["cal_quartical"]["mad_threshold_global"],
                })
            if min_uvw > 0:
                # GUESS: QuartiCal's select_uv_range is in metres, like minuvw_m
                quartical_opts["input_ms.select_uv_range"] = [float(min_uvw), 0.0]
            for name, gain_type, sols in terms:
                quartical_opts.update({
                    f"{name}.type": gain_type,
                    f"{name}.time_interval": str(int(sols[0])),
                    f"{name}.freq_interval": str(int(sols[1])),
                })
            # TODO: map cal_gain_cliplow/cliphigh and max_prior/post_error;
            # QuartiCal has no direct equivalent of CubiCal's gain clipping.
            recipe.add(
                "cab/quartical",
                step,
                quartical_opts,
                input=pipeline.input,
                output=pipeline.output,
                label=f"{step:s}:: Calibrate step {num:d} ms={msname:s}",
            )

    def restore(num, prod_path, mslist_out, enable_inter=True):
        key = "calibrate"
        # to achieve accurate restauration we need to reset all parameters properly
        matrix_type = config[key]["gain_matrix_type"][num - 1 if len(config[key]["gain_matrix_type"]) >= num else -1]

        # Decide if take diagonal terms into account
        if matrix_type == "Gain2x2":
            take_diag_terms = False
        else:
            take_diag_terms = True

        # set the update type correctly
        if matrix_type == "GainDiagPhase":
            gupdate = "phase-diag"
        elif matrix_type == "GainDiagAmp":
            gupdate = "amp-diag"
        elif matrix_type == "GainDiag":
            gupdate = "diag"
        elif matrix_type == "Gain2x2":
            gupdate = "full"
        elif matrix_type == "Fslope":
            gupdate = "phase-diag"
        else:
            raise ValueError(f"{matrix_type} is not a viable matrix_type")

        jones_chain = "G"
        gsols_ = [
            config[key]["gsols_timeslots"][num - 1 if num <= len(config[key]["gsols_timeslots"]) else -1],
            config[key]["gsols_chan"][num - 1 if num <= len(config[key]["gsols_chan"]) else -1],
        ]
        bsols_ = [
            config[key]["bsols_timeslots"][num - 1 if num <= len(config[key]["bsols_timeslots"]) else -1],
            config[key]["bsols_chan"][num - 1 if num <= len(config[key]["bsols_chan"]) else -1],
        ]
        gasols_ = [
            config[key]["gasols_timeslots"][num - 1 if num <= len(config[key]["gasols_timeslots"]) else -1],
            config[key]["gasols_chan"][num - 1 if num <= len(config[key]["gasols_chan"]) else -1],
        ]
        # If we are doing a calibration of phases and amplitudes on different timescale G is always phase
        # This cannot be combined with the earlier statement as bupdate needs to be equal to the original matrix.
        second_matrix_invoked = False
        if matrix_type == "GainDiag" or matrix_type == "Gain2x2":  # noqa: SIM102
            # Then check whether the scales different
            if (gasols_[0] != -1 and gasols_[0] != gsols_[0]) or (gasols_[1] != -1 and gasols_[1] != gsols_[1]):
                gupdate = "phase-diag"
                jones_chain += ",DD"
                second_matrix_invoked = True
                if gasols_[0] == -1:
                    gasols_[0] = gsols_[0]
                if gasols_[1] == -1:
                    gasols_[1] = gsols_[1]
        # If we want to interpolate our we get the interpolation interval

        if config["cal_bjones"]:
            jones_chain += ",B"
            bupdate = gupdate

        # select the right datasets
        if enable_inter:
            apmode = "ac"
        else:
            if CUBICAL_OUT[config[key]["output_data"][num - 1 if len(config[key]["output_data"]) >= num else -1]] == "sr":
                apmode = "ar"
            else:
                apmode = "ac"
        # if we have more than one matrix set the matrixtype correctly
        if len(jones_chain.split(",")) > 1:
            matrix_type = "Gain2x2"
        # Cubical does not at the moment apply the gains when the matrix
        #  is not complex2x2 (https://github.com/ratt-ru/CubiCal/issues/324).
        # Hence the following fix. This should be removed once the fix makes it into stimela.
        matrix_type = "Gain2x2"
        # Does solterm_niter  matter for applying?????
        solterm_niter = config["cal_cubical"]["solterm_niter"]
        sol_terms_add = []
        for term in jones_chain.split(","):
            sol_terms_add.append(str(solterm_niter[SOL_TERMS_INDEX[term]]))
        # loop through measurement sets
        for i, msname_out in enumerate(mslist_out):
            # Due to a bug in cubical full polarization datasets are not compliant with sel-diag: True
            # Hence this temporary fix.
            corrs = pipeline.get_msinfo(msname_out)["CORR"]["CORR_TYPE"]
            if len(corrs) > 2:
                take_diag_terms = False
            # End temp fix
            # Python is really the dumbest language ever so need deep
            #  copies else the none apply variables change along with apply
            gsols_apply = copy.deepcopy(gsols_)
            bsols_apply = copy.deepcopy(bsols_)
            gasols_apply = copy.deepcopy(gasols_)
            if enable_inter and config["transfer_apply_gains"]["interpolate"]["enable"]:
                time_chunk_apply = config["transfer_apply_gains"]["interpolate"]["timeslots_chunk"]
                freq_chunk_apply = config["transfer_apply_gains"]["interpolate"]["chan_chunk"]
            else:
                time_chunk_apply = copy.deepcopy(time_chunk)
                freq_chunk_apply = copy.deepcopy(freq_chunk)
            if enable_inter:
                # Read the time and frequency channels of the  'fullres'
                fullres_data = get_obs_data(msname_out)
                int_time_fullres = fullres_data["EXPOSURE"]
                channelsize_fullres = fullres_data["SPW"]["TOTAL_BANDWIDTH"][0] / fullres_data["SPW"]["NUM_CHAN"][0]
                caracal.log.info(f"Integration time of full-resolution data is: {int_time_fullres}")
                caracal.log.info(f"Channel size of full-resolution data is: {channelsize_fullres}")
                # Corresponding numbers for the self-cal -ed MS:
                avg_data = get_obs_data(mslist[i])
                int_time_avg = avg_data["EXPOSURE"]
                channelsize_avg = avg_data["SPW"]["TOTAL_BANDWIDTH"][0] / avg_data["SPW"]["NUM_CHAN"][0]
                caracal.log.info(f"Integration time of averaged data is: {int_time_avg}")
                caracal.log.info(f"Channel size of averaged data is:{channelsize_avg}")
                # Compare the channel and timeslot ratios:
                ratio_timeslot = int_time_avg / int_time_fullres
                ratio_channelsize = channelsize_avg / channelsize_fullres
                fromname = msname_out.replace(label_tgain, label)
                if not config["transfer_apply_gains"]["interpolate"]["enable"]:
                    gsols_apply[0] = int(ratio_timeslot * gsols_[0])
                    gsols_apply[1] = int(ratio_channelsize * gsols_[1])
                    time_chunk_apply = int(max(int(ratio_timeslot * gsols_[0]), time_chunk_apply)) if not (int(gsols_[0]) == 0 or time_chunk_apply == 0) else 0
                    freq_chunk_apply = int(max(int(ratio_channelsize * gsols_[1]), freq_chunk_apply)) if not (int(gsols_[1]) == 0 or freq_chunk_apply == 0) else 0
                else:
                    if config["transfer_apply_gains"]["interpolate"]["timeslots_int"] < 0:
                        gsols_apply[0] = int(ratio_timeslot * gsols_[0])
                    else:
                        gsols_apply[0] = config["transfer_apply_gains"]["interpolate"]["timeslots_int"]
                    if config["transfer_apply_gains"]["interpolate"]["chan_int"] < 0:
                        gsols_apply[1] = int(ratio_timeslot * gsols_[1])
                    else:
                        gsols_apply[1] = config["transfer_apply_gains"]["interpolate"]["chan_int"]
                    time_chunk_apply = int(max(int(ratio_timeslot * gsols_[0]), time_chunk_apply)) if not (int(gsols_[0]) == 0 or time_chunk_apply == 0) else 0
                    freq_chunk_apply = int(max(int(ratio_channelsize * gsols_[1]), freq_chunk_apply)) if not (int(gsols_[1]) == 0 or freq_chunk_apply == 0) else 0
            else:
                fromname = msname_out
                # First remove the later flags
                counter = num + 1
                remainder_flags = f"step_{counter:d}_2gc_flags"

                while counter < cal_niter:
                    counter += 1
                    remainder_flags += f",step_{counter:d}_2gc_flags"
                mspref = msname_out.split(".ms")[0].replace("-", "_")
                recipe.add(
                    "cab/flagms",
                    f"remove_2gc_flags-{mspref:s}",
                    {
                        "msname": msname_out,
                        "remove": remainder_flags,
                    },
                    input=pipeline.input,
                    output=pipeline.output,
                    label=f"remove-2gc_flags-{mspref:s}:: Remove 2GC flags",
                )

            # build cubical commands
            msbase = os.path.splitext(msname_out)[0]
            cubical_gain_interp_opts = {
                "data-ms": msname_out,
                "data-column": "DATA",
                "sel-ddid": sdm.dismissable(spwid),
                "sol-jones": jones_chain,
                "sol-term-iters": ",".join(sol_terms_add),
                "sel-diag": take_diag_terms,
                "dist-ncpu": ncpu,
                "dist-max-chunks": config["cal_cubical"]["dist_max_chunks"],
                "log-memory": True,
                "out-name": f"{get_dir_path(prod_path, pipeline):s}/{prefix:s}-{msbase:s}_{num:d}_restored_cubical",
                "out-mode": apmode,
                # "out-overwrite": config[key]['overwrite'],
                "out-overwrite": True,
                "weight-column": config["cal_cubical"]["weight_col"],
                "montblanc-dtype": "float",
                "g-solvable": True,
                "g-update-type": gupdate,
                "g-type": CUBICAL_MT[matrix_type],
                "g-time-int": int(gsols_apply[0]),
                "g-freq-int": int(gsols_apply[1]),
                "madmax-enable": config["cal_cubical"]["flag_madmax"],
                "madmax-plot": False,
                "madmax-threshold": config["cal_cubical"]["madmax_flag_thr"],
                "madmax-estimate": "corr",
                "madmax-offdiag": False,
                "dd-dd-term": False,
                "model-ddes": "never",
            }

            matrix_type = config[key]["gain_matrix_type"][num - 1 if len(config[key]["gain_matrix_type"]) >= num else -1]

            if gupdate == "phase-diag" and matrix_type == "Fslope":
                g_table_name = f"{get_dir_path(prod_path, pipeline):s}/{prefix:s}-g-delay-gains-{num:d}-{os.path.splitext(fromname)[0]:s}.parmdb:output"
            elif gupdate == "phase-diag":
                g_table_name = f"{get_dir_path(prod_path, pipeline):s}/{prefix:s}-g-phase-gains-{num:d}-{os.path.splitext(fromname)[0]:s}.parmdb:output"
            elif gupdate == "amp-diag":
                g_table_name = f"{get_dir_path(prod_path, pipeline):s}/{prefix:s}-g-amp-gains-{num:d}-{os.path.splitext(fromname)[0]:s}.parmdb:output"
            elif gupdate == "diag":
                g_table_name = f"{get_dir_path(prod_path, pipeline):s}/{prefix:s}-g-amp-phase-diag-gains-{num:d}-{os.path.splitext(fromname)[0]:s}.parmdb:output"
            elif gupdate == "full":
                g_table_name = f"{get_dir_path(prod_path, pipeline):s}/{prefix:s}-g-amp-phase-full-gains-{num:d}-{os.path.splitext(fromname)[0]:s}.parmdb:output"
            else:
                raise RuntimeError("Something has corrupted the application of the tables")
            if config["transfer_apply_gains"]["interpolate"]["enable"]:
                cubical_gain_interp_opts.update({"g-xfer-from": g_table_name})
            else:
                cubical_gain_interp_opts.update({"g-load-from": g_table_name})

            # expand
            if config["cal_bjones"]:
                if enable_inter:
                    if not config["transfer_apply_gains"]["interpolate"]["enable"]:
                        bsols_apply[0] = int(ratio_timeslot * bsols_[0])
                        bsols_apply[1] = int(ratio_channelsize * bsols_[1])
                        time_chunk_apply = int(max(int(ratio_timeslot * bsols_[0]), time_chunk_apply)) if not (int(bsols_[0]) == 0 or time_chunk_apply == 0) else 0
                        freq_chunk_apply = int(max(int(ratio_channelsize * bsols_[1]), freq_chunk_apply)) if not (int(bsols_[1]) == 0 or freq_chunk_apply == 0) else 0
                    else:
                        if config["transfer_apply_gains"]["interpolate"]["timeslots_int"] < 0:
                            bsols_apply[0] = int(ratio_timeslot * bsols_[0])
                        else:
                            bsols_apply[0] = config["transfer_apply_gains"]["interpolate"]["timeslots_int"]
                        if config["transfer_apply_gains"]["interpolate"]["chan_int"] < 0:
                            bsols_apply[1] = int(ratio_timeslot * bsols_[1])
                        else:
                            bsols_apply[1] = config["transfer_apply_gains"]["interpolate"]["chan_int"]
                        time_chunk_apply = int(max(int(ratio_timeslot * bsols_[0]), time_chunk_apply)) if not (int(bsols_[0]) == 0 or time_chunk_apply == 0) else 0
                        freq_chunk_apply = int(max(int(ratio_channelsize * bsols_[1]), freq_chunk_apply)) if not (int(bsols_[1]) == 0 or freq_chunk_apply == 0) else 0

                cubical_gain_interp_opts.update({
                    "b-update-type": bupdate,
                    "b-type": CUBICAL_MT[matrix_type],
                    "b-time-int": int(bsols_apply[0]),
                    "b-freq-int": int(bsols_apply[1]),
                    "b-solvable": False,
                })
                # Set the table name
                if bupdate == "phase-diag":
                    b_table_name = f"{get_dir_path(prod_path, pipeline):s}/{prefix:s}-b-phase-gains-{num:d}-{os.path.splitext(fromname)[0]:s}.parmdb:output"
                elif bupdate == "amp-diag":
                    b_table_name = f"{get_dir_path(prod_path, pipeline):s}/{prefix:s}-b-amp-gains-{num:d}-{os.path.splitext(fromname)[0]:s}.parmdb:output"
                elif bupdate == "diag":
                    b_table_name = f"{get_dir_path(prod_path, pipeline):s}/{prefix:s}-b-amp-phase-diag-gains-{num:d}-{os.path.splitext(fromname)[0]:s}.parmdb:output"
                elif bupdate == "full":
                    b_table_name = f"{get_dir_path(prod_path, pipeline):s}/{prefix:s}-b-amp-phase-full-gains-{num:d}-{os.path.splitext(fromname)[0]:s}.parmdb:output"
                else:
                    raise RuntimeError("Something has corrupted the application of the tables")
                if config["transfer_apply_gains"]["interpolate"]["enable"]:
                    cubical_gain_interp_opts.update({"b-xfer-from": b_table_name})
                else:
                    cubical_gain_interp_opts.update({"b-load-from": b_table_name})
            if second_matrix_invoked:
                if not config["transfer_apply_gains"]["interpolate"]["enable"]:
                    gasols_apply[0] = int(ratio_timeslot * gasols_[0])
                    gasols_apply[1] = int(ratio_channelsize * gasols_[1])
                    time_chunk_apply = int(max(int(ratio_timeslot * gasols_[0]), time_chunk_apply)) if not (int(gasols_[0]) == 0 or time_chunk_apply == 0) else 0
                    freq_chunk_apply = int(max(int(ratio_channelsize * gasols_[1]), freq_chunk_apply)) if not (int(gasols_[1]) == 0 or freq_chunk_apply == 0) else 0
                else:
                    if config["transfer_apply_gains"]["interpolate"]["timeslots_int"] < 0:
                        gasols_apply[0] = int(ratio_timeslot * gasols_[0])
                    else:
                        gasols_apply[0] = config["transfer_apply_gains"]["interpolate"]["timeslots_int"]
                    if config["transfer_apply_gains"]["interpolate"]["chan_int"] < 0:
                        gasols_apply[1] = int(ratio_timeslot * gasols_[1])
                    else:
                        gasols_apply[1] = config["transfer_apply_gains"]["interpolate"]["chan_int"]
                    time_chunk_apply = int(max(int(ratio_timeslot * gasols_[0]), time_chunk_apply)) if not (int(gasols_[0]) == 0 or time_chunk_apply == 0) else 0
                    freq_chunk_apply = int(max(int(ratio_channelsize * gasols_[1]), freq_chunk_apply)) if not (int(gasols_[1]) == 0 or freq_chunk_apply == 0) else 0

                cubical_gain_interp_opts.update({
                    "dd-update-type": "amp-diag",
                    "dd-type": CUBICAL_MT[matrix_type],
                    "dd-time-int": int(gasols_apply[0]),
                    "dd-freq-int": int(gasols_apply[1]),
                    "dd-solvable": False,
                })
                if config["transfer_apply_gains"]["interpolate"]["enable"]:
                    cubical_gain_interp_opts.update({
                        "dd-xfer-from": f"{get_dir_path(prod_path, pipeline):s}/{prefix:s}-g-amp-gains-{num:d}-{os.path.splitext(fromname)[0]:s}.parmdb:output"
                    })
                else:
                    cubical_gain_interp_opts.update({
                        "dd-load-from": f"{get_dir_path(prod_path, pipeline):s}/{prefix:s}-g-amp-gains-{num:d}-{os.path.splitext(fromname)[0]:s}.parmdb:output"
                    })
            cubical_gain_interp_opts.update({
                "data-time-chunk": time_chunk_apply,
                "data-freq-chunk": int(freq_chunk_apply),
            })
            # ensure proper logging for restore or interpolation
            if not enable_inter:
                step = f"restore_cubical_gains-{num:d}-{i:d}"
                stim_label = f"{step:s}:: restore cubical gains ms={msname_out:s}"
            else:
                step = f"apply_cubical_gains-{num:d}-{i:d}"
                stim_label = f"{step:s}:: Apply cubical gains ms={msname_out:s}"
            recipe.add(
                "cab/cubical",
                step,
                cubical_gain_interp_opts,
                input=pipeline.input,
                output=pipeline.output,
                shared_memory=config["cal_cubical"]["shared_mem"],
                label=stim_label,
            )
            recipe.run()
            # Empty job que after execution
            recipe.jobs = []

    def get_aimfast_data(filename=f"{pipeline.output:s}/{prefix:s}_fidelity_results.json"):
        "Extracts data from the json data file"
        with open(filename) as f:
            data = json.load(f)
        return data

    def get_obs_data(msname):
        "Extracts data from the json data file"
        return pipeline.get_msinfo(msname)

    def quality_check(n, field, enable=True):
        "Examine the aimfast results to see if they meet specified conditions"
        # If total number of iterations is reached stop
        global reset_cal

        if enable:
            # The recipe has to be executed at this point to get the image fidelity results

            recipe.run()
            # Empty job que after execution
            recipe.jobs = []
            if reset_cal >= 2:
                return False
            key = "aimfast"
            tol = config[key]["tol"]
            conv_crit = config[key]["convergence_criteria"]
            # Ensure atleast one iteration is ran to compare previous and subsequent images
            # And atleast one convergence criteria is specified
            if n >= 2 and not config["cal_meqtrees"]["two_step"] and conv_crit:
                fidelity_data = get_aimfast_data()
                conv_crit = [cc.upper() for cc in conv_crit]
                # Ensure atleast one iteration is ran to compare previous and subsequent images
                residual0 = fidelity_data[f"{prefix}_{field}_{n - 1}-residual"]
                residual1 = fidelity_data[f"{prefix}_{field}_{n}-residual"]
                # Unlike the other ratios DR should grow hence n-1/n < 1.

                if not pipeline.enable_task(config, "extract_sources"):
                    drratio = fidelity_data[f"{prefix}_{field}_{n - 1}-restored"]["DR"] / fidelity_data[f"{prefix}_{field}_{n}-restored"]["DR"]
                else:
                    drratio = residual0[f"{prefix}_{field}_{n - 1}-model"]["DR"] / residual1[f"{prefix}_{field}_{n}-model"]["DR"]

                # Dynamic range is important,
                if any(cc == "DR" for cc in conv_crit):
                    drweight = 0.8
                else:
                    drweight = 0.0
                # The other parameters should become smaller, hence n/n-1 < 1
                skewratio = residual1["SKEW"] / residual0["SKEW"]
                # We care about the skewness when it is large. What is large?
                # Let's go with 0.005 at that point it's weight is 0.5
                if any(cc == "SKEW" for cc in conv_crit):
                    skewweight = residual1["SKEW"] / 0.01
                else:
                    skewweight = 0.0
                kurtratio = residual1["KURT"] / residual0["KURT"]
                # Kurtosis goes to 3 so this way it counts for 0.5 when normal distribution
                if any(cc == "KURT" for cc in conv_crit):
                    kurtweight = residual1["KURT"] / 6.0
                else:
                    kurtweight = 0.0
                meanratio = residual1["MEAN"] / residual0["MEAN"]
                # We only care about the mean when it is large compared to the noise
                # When it deviates from zero more than 20% of the noise this is a problem
                if any(cc == "MEAN" for cc in conv_crit):
                    meanweight = residual1["MEAN"] / (residual1["STDDev"] * 0.2)
                else:
                    meanweight = 0.0
                noiseratio = residual1["STDDev"] / residual0["STDDev"]
                # The noise should not change if the residuals are gaussian in n-1.
                # However, they should decline in case the residuals are non-gaussian.
                # We want a weight that goes to 0 in both cases
                if any(cc == "STDDEV" for cc in conv_crit):
                    if residual0["KURT"] / 6.0 < 0.52 and residual0["SKEW"] < 0.01:
                        noiseweight = abs(1.0 - noiseratio)
                    else:
                        # If declining then noiseratio is small and that's good, If rising it is a real bad thing.
                        #  Hence we can just square the ratio
                        noiseweight = noiseratio
                else:
                    noiseweight = 0.0
                # A huge increase in DR can increase the skew and kurtosis
                # significantly which can mess up the calculations
                if drratio < 0.6:
                    skewweight = 0.0
                    kurtweight = 0.0

                # These weights could be integrated with the ratios however while testing I
                #  kept them separately such that the idea behind them is easy to interpret.
                # This  combines to total weigth of 1.2+0.+0.5+0.+0. so our total should be LT 1.7*(1-tol)
                # it needs to be slightly lower to avoid keeping fitting without improvement
                # Ok that is the wrong philosophy. Their weighted mean should be less than 1-tol that means improvement.
                # And the weights control how important each parameter is.
                HolisticCheck = (drratio * drweight + skewratio * skewweight + kurtratio * kurtweight + meanratio * meanweight + noiseratio * noiseweight) / (
                    drweight + skewweight + kurtweight + meanweight + noiseweight
                )
                if (1 - tol) < HolisticCheck:
                    caracal.log.info("Stopping criterion: " + " ".join([cc for cc in conv_crit]))
                    caracal.log.info(f"The calculated ratios DR={drratio:f}, Skew={skewratio:f}, Kurt={kurtratio:f}, Mean={meanratio:f}, Noise={noiseratio:f} ")
                    caracal.log.info(f"The weights used DR={drweight:f}, Skew={skewweight:f}, Kurt={kurtweight:f}, Mean={meanweight:f}, Noise={noiseweight:f} ")
                    caracal.log.info(f"{1 - tol:f} < {HolisticCheck:f}")
                    #   If we stop we want change the final output model to the previous iteration
                    global self_cal_iter_counter
                    reset_cal += 1
                    if reset_cal == 1:
                        self_cal_iter_counter -= 1
                    else:
                        self_cal_iter_counter -= 2

                    self_cal_iter_counter = max(self_cal_iter_counter, 1)
                    return False
        # If we reach the number of iterations we want to stop.
        if n == cal_niter + 1:
            caracal.log.info(f"Number of iterations to be done: {cal_niter:d}")
            return False
        # If no condition is met return true to continue
        return True

    def image_quality_assessment(num, img_dir, field):
        # Check if more than two calibration iterations to combine successive models
        # Combine models <num-1> (or combined) to <num> creat <num+1>-pybdsm-combine
        # This was based on thres_pix but change to model as when extract_sources = True is will take the last settings
        if len(config["calibrate"]["model"]) >= num:
            model = config["calibrate"]["model"][num - 1]
            if isinstance(model, str) and len(model.split("+")) == 2:
                mm = model.split("+")
                combine_models(mm, num, img_dir, field)
        else:
            model = str(num)
        # in case we are in the last round, imaging has made a model that is longer then the expected model column
        # Therefore we take this last model if model is not defined
        if num == cal_niter + 1:
            try:
                model.split()
            except NameError:
                model = str(num)

        step = "aimfast"
        aimfast_settings = {
            "residual-image": f"{img_dir:s}/{prefix:s}_{field:s}_{num:d}{mfsprefix:s}-residual.fits:output",
            "normality-test": config[step]["normality_model"],
            "area-factor": config[step]["area_factor"],
            "label": f"{prefix:s}_{field:s}_{num:d}",
            "outfile": f"{prefix:s}_fidelity_results.json",
        }

        # if we run pybdsm we want to use the  model as well. Otherwise we want to use the image.
        if pipeline.enable_task(config, "extract_sources"):
            if config["calibrate"].get("output_data")[-1] == "CORR_DATA":
                aimfast_settings.update({"tigger-model": f"{img_dir:s}/{prefix:s}_{field:s}_{num:d}-pybdsm.lsm.html:output"})
            else:
                # In the case of RES_DATA we need the combined models to compute the dynamic range.
                aimfast_settings.update({
                    "tigger-model": "{0:s}/{1:s}_{2:s}_{3:d}-pybdsm{4:s}.lsm.html:output".format(  # noqa: UP030
                        img_dir,
                        prefix,
                        field,
                        min(num, len(config["calibrate"].get("model"))),
                        "-combined" if len(model.split("+")) >= 2 else "",
                    )
                })

        else:
            # Use the image
            if (
                config["calibrate"]["output_data"][num - 1 if num <= len(config["calibrate"]["output_data"]) else -1] == "CORR_DATA"
                or config["calibrate"]["output_data"][num - 1 if num <= len(config["calibrate"]["output_data"]) else -1] == "CORRECTED_DATA"
            ):
                aimfast_settings.update({"restored-image": f"{img_dir:s}/{prefix:s}_{field:s}_{num:d}{mfsprefix:s}-image.fits:output"})

            else:
                try:
                    im = config["calibrate"]["output_data"].index("CORR_RES") + 1
                except ValueError:
                    im = num
                aimfast_settings.update({"restored-image": f"{img_dir:s}/{prefix:s}_{field:s}_{im:d}{mfsprefix:s}-image.fits:output"})
        recipe.add(
            "cab/aimfast",
            step,
            aimfast_settings,
            input=pipeline.output,
            output=pipeline.output,
            label=f"{step:s}_{num:d}:: Image fidelity assessment for {num:d}",
        )

    def aimfast_plotting(field):
        """Plot comparisons of catalogs and residuals"""

        # Get residuals to compare
        res_files = []
        residuals_compare = []
        for ii in range(1, cal_niter + 2):
            res_file = glob.glob(f"{pipeline.continuum:s}/image_{ii:d}/{prefix:s}_{field:s}_?-MFS-residual.fits")
            if res_file:
                res_files.append(res_file[0])
        res_files = sorted(res_files)

        for ii in range(len(res_files) - 1):
            residuals_compare.append(f"{res_files[ii].split(pipeline.output)[-1]:s}:output")
            residuals_compare.append(f"{res_files[ii + 1].split(pipeline.output)[-1]:s}:output")

        # Get models to compare
        model_files = []
        models_compare = []
        for ii in range(1, cal_niter + 2):
            model_file = glob.glob(f"{pipeline.continuum:s}/image_{ii:d}/{prefix:s}_{field:s}_?-pybdsm.lsm.html")
            if model_file:
                model_files.append(model_file[0])
        model_files = sorted(model_files)

        for ii in range(len(model_files) - 1):
            models_compare.append(f"{model_files[ii].split(pipeline.output)[-1]:s}:output")
            models_compare.append(f"{model_files[ii + 1].split(pipeline.output)[-1]:s}:output")

        if len(model_files) > 1:
            step = "aimfast-compare-models"

            recipe.add(
                "cab/aimfast",
                step,
                {"compare-models": models_compare, "tolerance": config["aimfast"]["radius"]},
                input=pipeline.input,
                output=pipeline.output,
                label="Plotting model comparisons",
            )

        if len(res_files) > 1:
            step = "aimfast-compare-random_residuals"

            recipe.add(
                "cab/aimfast",
                step,
                {
                    "compare-residuals": residuals_compare,
                    "area-factor": config["aimfast"]["area_factor"],
                    "data-points": 100,
                },
                input=pipeline.input,
                output=pipeline.output,
                label="Plotting random residuals comparisons",
            )

        if len(res_files) > 1 and len(model_files) > 1:
            step = "aimfast-compare-source_residuals"

            recipe.add(
                "cab/aimfast",
                step,
                {
                    "compare-residuals": residuals_compare,
                    "area-factor": config["aimfast"]["area_factor"],
                    "tigger-model": f"{model_files[-1].split(pipeline.output)[-1]:s}:output",
                },
                input=pipeline.input,
                output=pipeline.output,
                label="Plotting source residuals comparisons",
            )

    def aimfast_compare_online_catalog(field):
        """Compare local models to online catalog"""
        model_files = []
        # Get models to compare
        for ii in range(1, cal_niter + 2):
            model_file = glob.glob(f"{pipeline.continuum:s}/image_{ii:d}/{prefix:s}_{field:s}_?-pybdsm.lsm.html")
            if model_file:
                model_files.append(model_file[0].split(pipeline.output)[-1] + ":output")
        online_compare = sorted(model_files)

        if online_compare:
            step = "aimfast-compare-online_catalog"
            recipe.add(
                "cab/aimfast",
                step,
                {
                    "compare-online": online_compare,
                    "online-catalog": config["aimfast"]["online_catalog"]["catalog_type"],
                },
                input=pipeline.continuum,
                output=pipeline.output,
                label="Plotting online source catalog comparisons",
            )
            recipe.run()
            recipe.jobs = []

    def plotting_cubical_tables():
        """Plot self-cal gain tables"""

        step = "plot-solutions"
        gain_tables = glob.glob(
            "{0:s}/{1:s}/{2:s}/{3:s}".format(  # noqa: UP030
                pipeline.output,
                get_dir_path(pipeline.continuum, pipeline),
                "selfcal_products",
                f"{pipeline.prefix}*.parmdb",
            )
        )
        for gt in gain_tables:
            if any(key in gt for key in ["g-delay", "g-amp", "g-phase"]):
                gain_table_name = gt.split(pipeline.output)[-1]
                outname = gain_table_name.rsplit(".", 1)[0]
                recipe.add(
                    "cab/cubical_pgs",
                    step,
                    {
                        "files": f"{gain_table_name}:output",
                        "output-name": outname + "-G.png",
                        "gain": True,
                        "diag": config["cal_cubical"]["gain_plot"]["diag"],
                        "off-diag": config["cal_cubical"]["gain_plot"]["off_diag"],
                        "nrow": config["cal_cubical"]["gain_plot"]["nrow"],
                        "ncol": config["cal_cubical"]["gain_plot"]["ncol"],
                    },
                    input=pipeline.input,
                    output=pipeline.output,
                    label=f"{step:s}:: Plot gaincal phase : {gain_table_name:s}",
                )

    # decide which tool to use for calibration
    calwith = config["calibrate_with"].lower()
    if calwith == "meqtrees":
        calibrate = calibrate_meqtrees
    elif calwith == "cubical":
        calibrate = calibrate_cubical
    elif calwith == "quartical":
        calibrate = calibrate_quartical

    # if we use the new two_step analysis aimfast has to be run
    if config["cal_meqtrees"]["two_step"] and calwith == "meqtrees":
        config["aimfast"]["enable"] = True

    # if we do not run pybdsm we always need to output the corrected data column
    if not pipeline.enable_task(config, "extract_sources"):
        config["calibrate"]["output_data"] = [k.replace("CORR_RES", "CORR_DATA") for k in config["calibrate"]["output_data"]]

    if pipeline.enable_task(config, "aimfast"):  # noqa: SIM102
        # If aimfast plotting is enabled run source finder
        if config["aimfast"]["plot"]:
            config["extract_sources"]["enable"] = True

    target_iter = 0
    for target in all_targets:
        mslist = ms_dict[target]
        field = utils.filter_name(target)

        global self_cal_iter_counter
        self_cal_iter_counter = config["start_iter"]
        global reset_cal
        reset_cal = 0
        global trace_SN
        trace_SN = []
        global trace_matrix
        trace_matrix = []
        image_path = f"{pipeline.continuum:s}/image_{self_cal_iter_counter:d}"
        # I think it is best to always define selfcal_products as it might be needed for transfer gains or restore

        selfcal_products = "{0:s}/{1:s}".format(pipeline.continuum, "selfcal_products")  # noqa: UP030
        # When we do not start at iteration 1 we need to restore the data set
        if self_cal_iter_counter != 1:
            if not os.path.exists(image_path):
                raise OSError(f"Trying to restore step {self_cal_iter_counter - 1:d} but the correct direcory ({image_path:s}) does not exist.")
            restore(self_cal_iter_counter - 1, selfcal_products, mslist, enable_inter=False)

        if not os.path.exists(image_path):
            os.mkdir(image_path)

        mask_key = config["image"]["cleanmask_method"][self_cal_iter_counter - 1 if len(config["image"]["cleanmask_method"]) >= self_cal_iter_counter else -1]
        if pipeline.enable_task(config, "image"):
            if mask_key == "sofia":
                image_path = f"{pipeline.continuum:s}/image_0"
                if not os.path.exists(image_path):
                    os.mkdir(image_path)
                fake_image(target_iter, 0, get_dir_path(image_path, pipeline), mslist, field)
                recipe.run()
                recipe.jobs = []
                sofia_mask(target_iter, 0, get_dir_path(image_path, pipeline), field)
                config["image"]["cleanmask_method"].insert(
                    1,
                    config["image"]["cleanmask_method"][self_cal_iter_counter if len(config["image"]["cleanmask_method"]) > self_cal_iter_counter else -1],
                )
                image_path = f"{pipeline.continuum:s}/image_{self_cal_iter_counter:d}"
                image(target_iter, self_cal_iter_counter, get_dir_path(image_path, pipeline), mslist, field)
            elif mask_key == "breizorro":
                if self_cal_iter_counter == 1:
                    image_path = f"{pipeline.continuum:s}/image_{0:d}"
                    if not os.path.exists(image_path):
                        os.mkdir(image_path)
                    fake_image(target_iter, 0, get_dir_path(image_path, pipeline), mslist, field)
                    breizorro_mask(target_iter, 0, get_dir_path(image_path, pipeline), field)
                    recipe.run()
                    recipe.jobs = []
                    image(target_iter, self_cal_iter_counter, get_dir_path(image_path, pipeline), mslist, field)
                else:
                    image_path = f"{pipeline.continuum:s}/image_{self_cal_iter_counter:d}"
                    image(target_iter, self_cal_iter_counter, get_dir_path(image_path, pipeline), mslist, field)
            else:
                image(target_iter, self_cal_iter_counter, get_dir_path(image_path, pipeline), mslist, field)
        if pipeline.enable_task(config, "extract_sources"):
            extract_sources(target_iter, self_cal_iter_counter, get_dir_path(image_path, pipeline), field)
        if pipeline.enable_task(config, "aimfast"):
            image_quality_assessment(self_cal_iter_counter, get_dir_path(image_path, pipeline), field)

        while quality_check(self_cal_iter_counter, field, enable=pipeline.enable_task(config, "aimfast")):
            if pipeline.enable_task(config, "calibrate"):
                if not os.path.exists(selfcal_products):
                    os.mkdir(selfcal_products)
                calibrate(
                    target_iter,
                    self_cal_iter_counter,
                    selfcal_products,
                    get_dir_path(image_path, pipeline),
                    mslist,
                    field,
                )
            mask_key = config["image"]["cleanmask_method"][self_cal_iter_counter if len(config["image"]["cleanmask_method"]) > self_cal_iter_counter else -1]
            if mask_key == "sofia" and self_cal_iter_counter != cal_niter + 1 and pipeline.enable_task(config, "image"):
                sofia_mask(target_iter, self_cal_iter_counter, get_dir_path(image_path, pipeline), field)
                recipe.run()
                recipe.jobs = []
            elif mask_key == "breizorro" and self_cal_iter_counter != cal_niter + 1 and pipeline.enable_task(config, "image"):
                breizorro_mask(target_iter, self_cal_iter_counter, get_dir_path(image_path, pipeline), field)
                recipe.run()
                recipe.jobs = []
            self_cal_iter_counter += 1
            image_path = f"{pipeline.continuum:s}/image_{self_cal_iter_counter:d}"
            if not os.path.exists(image_path):
                os.mkdir(image_path)
            if pipeline.enable_task(config, "image"):
                image(target_iter, self_cal_iter_counter, get_dir_path(image_path, pipeline), mslist, field)
            if pipeline.enable_task(config, "extract_sources"):
                extract_sources(target_iter, self_cal_iter_counter, get_dir_path(image_path, pipeline), field)
            if pipeline.enable_task(config, "aimfast"):
                image_quality_assessment(self_cal_iter_counter, get_dir_path(image_path, pipeline), field)

        # Copy plots from the selfcal_products to the diagnotic plots IF calibrate OR transfer_gains is enabled
        if pipeline.enable_task(config, "calibrate") or pipeline.enable_task(config, "transfer_apply_gains"):
            selfcal_products = "{0:s}/{1:s}".format(pipeline.continuum, "selfcal_products")  # noqa: UP030
            plot_path = "{0:s}/{1:s}".format(pipeline.diagnostic_plots, "selfcal")  # noqa: UP030
            if not os.path.exists(plot_path):
                os.mkdir(plot_path)

            selfcal_plots = glob.glob(f"{selfcal_products:s}/{pipeline.prefix:s}*.png")
            for plot in selfcal_plots:
                shutil.copyfile(plot, f"{plot_path:s}/{os.path.basename(plot):s}")

        if pipeline.enable_task(config, "transfer_apply_gains"):
            mslist_out = ms_dict_tgain[target]
            if self_cal_iter_counter > cal_niter:
                restore(self_cal_iter_counter - 1, selfcal_products, mslist_out, enable_inter=True)
            else:
                restore(self_cal_iter_counter, selfcal_products, mslist_out, enable_inter=True)

        if pipeline.enable_task(config, "aimfast"):
            if config["aimfast"]["plot"]:
                aimfast_plotting(field)
                recipe.run()
                # Empty job que after execution
                recipe.jobs = []

            if config["aimfast"]["online_catalog"] and config["aimfast"]["online_catalog"].get("enable", False):
                aimfast_compare_online_catalog(field)
                recipe.run()
                # Empty job que after execution
                recipe.jobs = []

            # Move the aimfast html plots
            plot_path = "{0:s}/{1:s}".format(pipeline.diagnostic_plots, "selfcal")  # noqa: UP030
            if not os.path.exists(plot_path):
                os.mkdir(plot_path)
            aimfast_plots = glob.glob("{0:s}/{1:s}".format(pipeline.output, "*.html"))  # noqa: UP030
            for plot in aimfast_plots:
                shutil.copyfile(plot, f"{plot_path:s}/{os.path.basename(plot):s}")
                os.remove(plot)

        try:
            if calwith == "cubical" and config["cal_cubical"]["gain_plot"]["enable"]:
                plotting_cubical_tables()
        # TODO(Sphe) this need catch a specific exception here
        except:  # noqa: E722
            caracal.log.warning("Please check if the gain tables exist.")
            caracal.log.warninf("No plotting performed.")

        if pipeline.enable_task(config, "restore_model"):
            if config["restore_model"]["model"]:
                num = config["restore_model"]["model"]
                if isinstance(num, str) and len(num.split("+")) == 2:
                    mm = num.split("+")
                    if int(mm[-1]) > self_cal_iter_counter:
                        num = str(self_cal_iter_counter)
            else:
                extract_sources = len(config["extract_sources"]["thr_isl"])
                if extract_sources > 1:
                    num = f"{self_cal_iter_counter - 1:d}+{self_cal_iter_counter:d}"
                else:
                    num = self_cal_iter_counter
            if isinstance(num, str) and len(num.split("+")) == 2:
                mm = num.split("+")
                models = [
                    f"{get_dir_path(pipeline.continuum, pipeline):s}/image_{m:s}/{prefix:s}_{field:s}_{m:s}-pybdsm.lsm.html\
:output"
                    for m in mm
                ]
                final = f"{get_dir_path(pipeline.continuum, pipeline):s}/image_{mm[-1]:s}/{prefix:s}_{field:s}_final-pybdsm.lsm.html\
:output"

                step = "create-final_lsm-{0:s}-{1:s}".format(*mm)  # noqa: UP030
                recipe.add(
                    "cab/tigger_convert",
                    step,
                    {
                        "input-skymodel": models[0],
                        "append": models[1],
                        "output-skymodel": final,
                        "rename": True,
                        "force": True,
                    },
                    input=pipeline.input,
                    output=pipeline.output,
                    label=f"{step:s}:: Combined models",
                )

            elif isinstance(num, str) and num.isdigit():
                inputlsm = f"{get_dir_path(pipeline.continuum, pipeline):s}/image_{num:s}/{prefix:s}_{field:s}_{num:s}-pybdsm.lsm.html\
:output"
                final = f"{get_dir_path(pipeline.continuum, pipeline):s}/image_{num:s}/{prefix:s}_{field:s}_final-pybdsm.lsm.html\
:output"
                step = f"create-final_lsm-{num:s}"
                recipe.add(
                    "cab/tigger_convert",
                    step,
                    {
                        "input-skymodel": inputlsm,
                        "output-skymodel": final,
                        "rename": True,
                        "force": True,
                    },
                    input=pipeline.input,
                    output=pipeline.output,
                    label=f"{step:s}:: Combined models",
                )
            else:
                raise ValueError("restore_model_model should be integer-valued string or indicate which models to be append, eg. 2+3")

            if config["restore_model"]["clean_model"]:
                num = int(config["restore_model"]["clean_model"])
                num = min(num, self_cal_iter_counter)

                conv_model = f"{get_dir_path(pipeline.continuum, pipeline):s}/image_{num:d}/{prefix:s}_{field:s}-convolved_model.fits\
:output"
                recipe.add(
                    "cab/fitstool",
                    "subtract-model",
                    {
                        "image": [
                            f"{get_dir_path(pipeline.continuum, pipeline):s}/image_{num:d}/{prefix:s}_{target:s}_{num:d}{mfsprefix:s}-{im:s}.fits\
:output"
                            for im in ("image", "residual")
                        ],
                        "output": conv_model,
                        "diff": True,
                        "force": True,
                    },
                    input=pipeline.input,
                    output=pipeline.output,
                    label=f"{step:s}:: Make convolved model",
                )

                with_cc = f"{get_dir_path(pipeline.continuum, pipeline):s}/image_{num:d}/{prefix:s}_{field:s}-with_cc.fits:output"
                recipe.add(
                    "cab/fitstool",
                    "add-cc",
                    {
                        "image": [
                            f"{get_dir_path(pipeline.continuum, pipeline):s}/image_{num:d}/{prefix:s}_{field:s}_{num:d}{mfsprefix:s}-image.fits:output",
                            conv_model,
                        ],
                        "output": with_cc,
                        "sum": True,
                        "force": True,
                    },
                    input=pipeline.input,
                    output=pipeline.output,
                    label=f"{step:s}:: Add clean components",
                )

                recipe.add(
                    "cab/tigger_restore",
                    "tigger-restore",
                    {
                        "input-image": with_cc,
                        "input-skymodel": final,
                        "output-image": f"{get_dir_path(pipeline.continuum, pipeline):s}/image_{num:d}/{prefix:s}_{field:s}.fullrest.fits",
                        "force": True,
                    },
                    input=pipeline.input,
                    output=pipeline.output,
                    label=f"{step:s}:: Add extracted skymodel",
                )

        for i, msname in enumerate(mslist):
            if pipeline.enable_task(config, "flagging_summary"):
                step = f"flagging_summary-selfcal-ms{i:d}"
                recipe.add(
                    "cab/flagstats",
                    step,
                    {
                        "msname": msname,
                        "plot": True,
                        "outfile": (f"{prefix:s}-{wname:s}-selfcal-summary-{i:d}.json"),
                        "htmlfile": (f"{prefix:s}-{wname:s}-selfcal-summary-plots-{i:d}.html"),
                    },
                    input=pipeline.input,
                    output=pipeline.diagnostic_plots,
                    label=f"{step:s}:: Flagging summary  ms={msname:s}",
                )

        if pipeline.enable_task(config, "transfer_model"):
            image_path = f"{pipeline.continuum:s}/image_{self_cal_iter_counter:d}"
            crystalball_model = config["transfer_model"]["model"]
            mslist_out = ms_dict_tmodel[target]
            if crystalball_model == "auto":
                crystalball_model = f"{get_dir_path(image_path, pipeline):s}/{prefix:s}_{field:s}_{self_cal_iter_counter:d}-sources.txt"
            for i, msname in enumerate(mslist_out):
                step = f"transfer_model-field{target_iter:d}-ms{i:d}"
                recipe.add(
                    "cab/crystalball",
                    step,
                    {
                        "ms": msname,
                        "sky-model": crystalball_model + ":output",
                        "row-chunks": config["transfer_model"]["row_chunks"],
                        "model-chunks": config["transfer_model"]["model_chunks"],
                        "within": sdm.dismissable(config["transfer_model"]["within"] or None),
                        "points-only": config["transfer_model"]["points_only"],
                        "num-sources": sdm.dismissable(config["transfer_model"]["num_sources"]),
                        "num-workers": sdm.dismissable(config["transfer_model"]["num_workers"]),
                        "memory-fraction": config["transfer_model"]["mem_frac"],
                    },
                    input=pipeline.input,
                    output=pipeline.output,
                    label=f"{step:s}:: Transfer model {crystalball_model:s} to ms={msname:s}",
                )

        target_iter += 1  # noqa: SIM113

    i = 0
    # Write and manage flag versions only if flagging tasks are being
    # executed on these .MS files
    if flag_main_ms:
        for i, m in enumerate(all_msfile):
            substep = f"save-{flags_after_worker:s}-ms{i:d}"
            manflags.add_cflags(pipeline, recipe, flags_after_worker, m, cab_name=substep, overwrite=config["overwrite_flagvers"])

    i += 1
    if pipeline.enable_task(config, "transfer_apply_gains"):
        for j, m in enumerate(all_msfile_tgain):
            substep = f"save-{flags_after_worker:s}-ms{i + j:d}"
            manflags.add_cflags(pipeline, recipe, flags_after_worker, m, cab_name=substep, overwrite=config["overwrite_flagvers"])
