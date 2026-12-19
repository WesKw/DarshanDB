#!/bin/bash

export ATLAS_LOCAL_ROOT_BASE="/cvmfs/atlas.cern.ch/repo/ATLASLocalRootBase"
alias setupATLAS="source ${ATLAS_LOCAL_ROOT_BASE}/user/atlasLocal/Setup.sh"
export FORMAT="PHYSLITE"
export DARSHAN_CONFIG="configs/local_config.env"
export RUN_WRAPPER="${HOME}/DarshanDB/darshandb/generation/run_payload.sh"

main() {
    # Setup environment
    starting_dir=$(pwd)
    nproc=$1

    for container in ("none" "podman" "apptainer"); do
        # all work is done in tmp
        mkdir -p "/tmp/workdir/$container"
        temp_work_directory="/tmp/workdir/$container"
        echo $temp_work_directory
        cd $temp_work_directory

        case "$container" in
            "none")
                echo "Do nothing for now"
                ;;
            "podman")
                # we have to do some custom work to use podman since it does not work properly with setupATLAS on Perlmutter
                podman-hpc shared-run --rm --cvmfs --replace --mount type=tmpfs,tmpfs-size=0,target=/dev/shm --mount type=bind,src=/tmp/wkwiecin/,target=/tmp/wkwiecin/ --mount type=bind,src=/global/homes/w/wkwiecin/,target=/global/homes/w/wkwiecin --mount type=bind,src=/pscratch/sd/w/wkwiecin/,target=/pscratch/sd/w/wkwiecin --env-file /global/homes/w/wkwiecin/PerlmutterExperimentSetup/shifter.env -e ATLAS_LOCAL_ROOT_BASE=/cvmfs/atlas.cern.ch/repo/ATLASLocalRootBase -e DARSHAN_LOG_PATH=/global/homes/w/wkwiecin/darshanlogs registry.cern.ch/atlasadc/atlas-grid-almalinux9 /global/homes/w/wkwiecin/PerlmutterExperimentSetup/run_wrapper.sh /global/homes/w/wkwiecin/PerlmutterExperimentSetup/$experiment $i $no_procs $workdir $DARSHAN_CONFIG $ath_release $limit_cores $logfile
                setupATLAS \ 
                    -c el9 \ 
                    -m ${HOME} \ 
                    --swtype="$container" \
                    -r ". ${RUN_WRAPPER} $nprocs $DARSHAN_CONFIG > $logfile 2>&1"
                ;;
            "apptainer")
                # apptainer comes with cvmfs, using apptainer through setupATLAS is usual way
                setupATLAS \ 
                    -c el9 \ 
                    -m ${HOME} \ 
                    --swtype="$container" \
                    -r ". ${RUN_WRAPPER} $nprocs $DARSHAN_CONFIG > $logfile 2>&1"
            *)
                echo "No container"
                ;;
        esac

        # move logs into database once done

    done;

    # for i in $(seq $start $end); do

    #     case "$container" in
    #         "none")
    #             rm -rf $workdir # clear the workdir before doing anything
    #             logfile=$workdir/exp.log
    #             mkdir -p $workdir
    #             # echo $workdir
    #             storage_dir=$(create_storage_directory $exp_name $exp_type $nproc $container $storage_location $extra_option $i)
    #             echo $storage_dir
    #             . ./$exp $i $nproc $workdir $DARSHAN_CONFIG $ath_release $extra_option > $logfile 2>&1
    #             # . ./$exp $i $nproc $workdir $DARSHAN_CONFIG $ath_release $limit_to_one_core
    #             # clear the storage directory just in case
    #             rm -rf $storage_dir/*
    #             cp -r $workdir/* $storage_dir
    #             ;;
    #         "apptainer")
    #             ;;
    #         "podman")
    #             # we have to do some custom work to use podman since it does not work properly with setupATLAS on Perlmutter
    #             # storage_dir=$(create_storage_directory $exp_name $exp_type $no_procs $container_runtime $storage_location $limit_cores $i)
    #             mkdir -p $storage_location/exps/$exp_name/$exp_type/$no_procs/$container_runtime/$limit_cores/$i
    #             podman-hpc shared-run --rm --cvmfs --replace --mount type=tmpfs,tmpfs-size=0,target=/dev/shm --mount type=bind,src=/tmp/wkwiecin/,target=/tmp/wkwiecin/ --mount type=bind,src=/global/homes/w/wkwiecin/,target=/global/homes/w/wkwiecin --mount type=bind,src=/pscratch/sd/w/wkwiecin/,target=/pscratch/sd/w/wkwiecin --env-file /global/homes/w/wkwiecin/PerlmutterExperimentSetup/shifter.env -e ATLAS_LOCAL_ROOT_BASE=/cvmfs/atlas.cern.ch/repo/ATLASLocalRootBase -e DARSHAN_LOG_PATH=/global/homes/w/wkwiecin/darshanlogs registry.cern.ch/atlasadc/atlas-grid-almalinux9 /global/homes/w/wkwiecin/PerlmutterExperimentSetup/run_wrapper.sh /global/homes/w/wkwiecin/PerlmutterExperimentSetup/$experiment $i $no_procs $workdir $DARSHAN_CONFIG $ath_release $limit_cores $logfile
    #             cp -r $workdir/* $storage_location/exps/$exp_name/$exp_type/$no_procs/$container_runtime/$limit_cores/$i
    #             ;;
    #         *)
    #             echo "Unknown container"
    #             ;;
    #     esac
    # done
}

main $1 $2 $3 $4 $5 $6 $7