#!/usr/bin/env bash

set -euo pipefail

cd /mnt/c/Users/riadb/VTC-Data-Platform

export PATH="$HOME/.local/bin:$PATH"
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
export GOOGLE_APPLICATION_CREDENTIALS="/mnt/c/Users/riadb/AppData/Roaming/gcloud/application_default_credentials.json"
export SPARK_LOCAL_DIRS="$HOME/spark_temp"

case "${1:-}" in
    spark)
        source "$HOME/.venvs/vtc-spark/bin/activate"
        python spark/process_gps.py --mode incremental
        ;;
    bruin)
        bruin run --only checks bruin/
        ;;
    *)
        echo "Usage: run_ubuntu.sh {spark|bruin}"
        exit 1
        ;;
esac
