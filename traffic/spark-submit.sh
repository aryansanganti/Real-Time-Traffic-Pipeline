#!/bin/sh
set -eu

set -- --master 'local[3]' --driver-memory "${SPARK_DRIVER_MEMORY:-1g}" "$@"
for jar in /opt/spark-connectors/*.jar; do
    jars="${jars:+$jars,}$jar"
done
exec spark-submit --jars "$jars" "$@"
