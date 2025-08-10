#!/bin/bash

set -e

if [ -e "/opt/airflow/requirement.txt" ]; then
  $(command python) pip install --upgrade pip
  $(command -v pip) install --user -r requirement.txt
fi


if [ ! -e "/opt/airflow/airflow.db" ];then
  airflow db init && \
  airflow users create \
    --username admin \
    --firstname sachin \
    --lastname singh \
    --role Admin \
    --email role@Admin.com \
    --password admin
fi

$(command -v airflow) db upgrade

exec airflow webserver