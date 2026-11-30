from dagster import asset, MaterializeResult, MetadataValue
from salary_sensei.utils.downloader import download_survey


@asset
def collect_salary_data() -> MaterializeResult:
    file_path = download_survey()

    return MaterializeResult(
        metadata={
            "Arquivo baixado": MetadataValue.path(str(file_path)),
            "Status": "Download concluído",
        }
    )