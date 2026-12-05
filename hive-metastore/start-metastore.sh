#!/bin/sh
set -eu

export PGPASSWORD="${METASTORE_DB_PASSWORD:?}"
tables=$(psql -X -v ON_ERROR_STOP=1 -h "${METASTORE_DB_HOST:?}" \
    -U "${METASTORE_DB_USER:?}" -d "${METASTORE_DB_NAME:?}" -Atc \
    "SELECT count(*) FROM pg_catalog.pg_tables WHERE schemaname = 'public'")
unset PGPASSWORD

export HIVE_CONF_DIR=/opt/hive/conf
export HADOOP_CLIENT_OPTS="${HADOOP_CLIENT_OPTS:-} -Xmx1G ${SERVICE_OPTS:-}"
if [ "$tables" -gt 0 ]; then
    /opt/hive/bin/schematool -dbType postgres -info
else
    /opt/hive/bin/schematool -dbType postgres -initSchema
fi

exec /opt/hive/bin/hive --skiphadoopversion --skiphbasecp --service metastore