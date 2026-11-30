import json
import requests

from dagster import sensor, RunRequest, SkipReason


GITHUB_API = (
    "https://api.github.com/repos/StackExchange/Survey/"
    "contents/packages/archive"
)


@sensor(
    job_name="salary_pipeline",
    minimum_interval_seconds=86400,
)
def stackoverflow_survey_sensor(context):

    response = requests.get(
        GITHUB_API,
        headers={"Accept": "application/vnd.github+json"},
        timeout=30,
    )
    response.raise_for_status()

    folders = response.json()

    # Encontrar o ano mais recente da pesquisa
    years = [
        int(item["name"])
        for item in folders
        if item["type"] == "dir"
        and item["name"].isdigit()
    ]

    if not years:
        return SkipReason("Nenhuma pesquisa encontrada.")

    latest_year = max(years)

    # Consultar a versão do CSV mais recente
    csv_url = (
        f"{GITHUB_API}/{latest_year}/survey_results_public.csv"
    )

    csv_response = requests.get(
        csv_url,
        headers={"Accept": "application/vnd.github+json"},
        timeout=30,
    )
    csv_response.raise_for_status()

    csv_info = csv_response.json()
    latest_sha = csv_info["sha"]

    current_version = {
        "year": latest_year,
        "sha": latest_sha,
    }

    previous_version = context.cursor

    # Primeira execução: registrar a versão atual
    if previous_version is None:
        context.update_cursor(json.dumps(current_version))

        return SkipReason(
            f"Monitoramento iniciado. Versão atual: {latest_year}."
        )

    previous_version = json.loads(previous_version)

    # Verificar se houve atualização
    if current_version != previous_version:

        context.update_cursor(json.dumps(current_version))

        yield RunRequest(
            run_key=f"{latest_year}-{latest_sha}",
            tags={
                "source": "stackoverflow_survey",
                "survey_year": str(latest_year),
            },
        )

    if previous_version is None:
        context.update_cursor(json.dumps(current_version))

        yield SkipReason(
            f"Monitoramento iniciado. Versão atual: {latest_year}."
        )
        return