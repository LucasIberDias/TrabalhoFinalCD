from dagster import asset

@asset
def salary_sensei_status():
    return "SalarySensei iniciado com sucesso!"