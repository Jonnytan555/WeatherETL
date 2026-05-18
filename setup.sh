#!/bin/bash
sudo apt update -y
sudo apt install python3-pip python3-venv -y

python3 -m venv airflow_venv
source airflow_venv/bin/activate

pip install -r requirements.txt

airflow db migrate

airflow users create \
    --username admin \
    --password admin \
    --firstname Admin \
    --lastname User \
    --role Admin \
    --email admin@example.com

mkdir -p ~/airflow/dags
