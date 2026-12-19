#!/bin/bash

# A script that acts as a payload for running derivations with darshan.
# This script is intended to be ran in a container, and acts a test data
# generation source for the darshandb.

export ATLAS_LOCAL_ROOT_BASE=/cvmfs/atlas.cern.ch/repo/ATLASLocalRootBase
export DARSHAN_LOG_PATH=$HOME/darshanlogs
export FORMAT="PHYSLITE"
export INPUT_AOD_FILE=""

__run_derivation_physlite() {
    # gather job arguments
    nprocs=${1}
    nevents=$((${nprocs} * 1000)) # 1000 events per process for weak scaling.
    config=$2

    # run setupATLAS
    source ${ATLAS_LOCAL_ROOT_BASE}/user/atlasLocalSetup.sh

    # setup atlas release
    asetup Athena,main,latest

    # load darshan with params
    lsetup darshan

    export DARSHAN_BASE_DIR=$DARSHAN_INSTALLEDDIR
    export DARSHAN_LOGPATH=$(pwd)
    export DARSHAN_LOGDIR=$(pwd)
    export DARSHAN_CONFIG_PATH=${darshan_config}
    export DARSHAN_DUMP_CONFIG=0

    # generate and set a unique id for the job
    export ATLAS_JOB_TOKEN=$(python3 -c "import secrets; print(secrets.randbits(63))")
    export DARSHAN_JOBID=ATLAS_JOB_TOKEN    

    echo 'using Darshan lib ' $DARSHAN_BASE_DIR
    echo 'using Darshan config ' $DARSHAN_CONFIG_PATH
    echo 'store Darshan log in ' $DARSHAN_LOGDIR
    echo 'Job ID is ' $ATLAS_JOB_TOKEN

    mkdir -p $DARSHAN_LOGDIR/$(date +%Y)/$(date +%-m)/$(date +%-d)
    subfolder=$(date +'%Y/%m/%d')
    logfolder=$DARSHAN_LOGDIR/${subfolder//"/0"/"/"}
    echo Running with nevents=$nevents, formats=$FORMAT

    # setup job
    job_suffix=$(date +%s)
    workingdir=./$job_suffix
    mkdir -p $workingdir
    echo "working in $workingdir"

    # Just use TTree for now
    drv_cmd=" --athenaopts=--preloadlib=$DARSHAN_BASE_DIR/lib/libdarshan.so "
    drv_cmd+=" --sharedWriter true --parallelCompression true"

    # print pid in pre-exec
    print_pid="import os;print(\"PID:\",os.getpid());"

    # save darshan config    
    echo Copy darshan config $darshan_config to $workingdir
    cp -v $darshan_config $workingdir
    echo [$SECONDS]copy darshan setup to $workingdir

    # run the derivation job
    ATHENA_CORE_NUMBER=${nprocs} Derivation_tf.py \ 
        --inputAODFile=${INPUT_AOD_FILE} --maxEvents ${nevents} \ 
        --multiprocess True  --athenaMPMergeTargetSize "DAOD_*:0" \ 
        --formats ${format//_/ } --outputDAODFile pool.root.1 \ 
        --CA "all:True" --preExec "${print_pid}" \ 
        --postExec "default:cfg.getService(\"AthMpEvtLoopMgr\").ExecAtPreFork=[\"AthCondSeq\"];" \ 
        --multithreadedFileValidation False \ 
        --imf False ${drv_cmd} 2>&1 |tee $workingdir/job_output.log

    echo "Derivation complete"

    # save worker mapping to darshan logs
    # ls -ltrh $logfolder
    # for lfile in $(find $workingdir -type f -name 'log.*')
    # do
    #     echo "logfile=${lfile}"
    #     l=$(grep -e 'PID: ' $lfile)
    #     _pid=$(python3 -c "print('$l'.split(' ')[-1])")
    #     echo job_pid=$_pid
    #     echo Searching for ${logfolder}/*_python_id${_pid}-*.darshan $workingdir
    #     mv -f $logfolder/*_python_id${_pid}-*.darshan $workingdir
    #     export PYTHONPATH=$HOME/.local/lib/python3.11/site-packages:$PYTHONPATH
    #     python ~/DerivationExperimentSetup/generate_file_trace_csv.py --pid "${_pid}" --logdir "${workingdir}" --workers "${workingdir}/athenaMP-workers-Derivation-DerivationFramework"
    # done
    # echo "Done."

    # remove DAOD output
    rm DAOD_PHYSLITE.pool.root.1
    # echo $? > __exitcode;
}


# Execute the main function
run_general_weak $1 $2