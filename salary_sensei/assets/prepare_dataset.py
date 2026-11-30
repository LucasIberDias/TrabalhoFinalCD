import pandas as pd
from pathlib import Path
from dagster import asset, MaterializeResult, MetadataValue


@asset(deps=["inspect_salary_dataset"])
def prepare_salary_dataset() -> MaterializeResult:
    source = Path("data/raw/survey_results_public.csv")
    destination = Path("data/processed/salary_dataset.csv")

    columns = [
        "Role",
        "Country",
        "WorkExp",
        "YearsCode",
        "LanguagesHaveWorkedWith",
        "DatabasesHaveWorkedWith",
        "WebFrameworkHaveWorkedWith",
        "CloudPlatHaveWorkedWith",
        "DevIDEHaveWorkedWith",
        "ConvertedCompYearly",
    ]

    # Carregar somente as colunas selecionadas
    df = pd.read_csv(source, usecols=columns, low_memory=False)

    # Manter somente profissionais do Brasil
    df = df[df["Country"] == "Brazil"].copy()

    # Converter remuneração para formato numérico
    df["ConvertedCompYearly"] = pd.to_numeric(
        df["ConvertedCompYearly"], errors="coerce"
    )

    # Remover registros sem informações essenciais
    df = df.dropna(
        subset=["Role", "Country", "ConvertedCompYearly"]
    )

    # Remover remunerações inválidas
    df = df[df["ConvertedCompYearly"] > 0]

    # Salvar dataset preparado
    destination.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(destination, index=False)

    return MaterializeResult(
        metadata={
            "País selecionado": "Brasil",
            "Registros preparados": len(df),
            "Colunas utilizadas": MetadataValue.json(columns),
            "Arquivo gerado": MetadataValue.path(str(destination)),
        }
    )