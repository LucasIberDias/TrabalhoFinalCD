from dagster import Definitions, define_asset_job

from salary_sensei.assets.first_asset import salary_sensei_status
from salary_sensei.assets.collect_data import collect_salary_data
from salary_sensei.assets.inspect_dataset import inspect_salary_dataset
from salary_sensei.assets.prepare_dataset import prepare_salary_dataset
from salary_sensei.assets.transform_dataset import transform_salary_dataset
from salary_sensei.assets.train_model import train_salary_model

from salary_sensei.sensors.stackoverflow_sensor import (
    stackoverflow_survey_sensor,
)

# Workflow que executa os assets do projeto
salary_pipeline = define_asset_job(
    name="salary_pipeline",
    selection="*",
)

# Definições do Dagster
defs = Definitions(
    assets=[
        salary_sensei_status,
        collect_salary_data,
        inspect_salary_dataset,
        prepare_salary_dataset,
        transform_salary_dataset,
        train_salary_model,
    ],
    jobs=[
        salary_pipeline,
    ],
    sensors=[
        stackoverflow_survey_sensor,
    ],
)