import pandas as pd
from pathlib import Path
from dagster import asset, AssetKey, MaterializeResult, MetadataValue


@asset(deps=[AssetKey("prepare_salary_dataset")])
def transform_salary_dataset() -> MaterializeResult:
    source = Path("data/processed/salary_dataset.csv")
    destination = Path("data/processed/salary_dataset_transformed.csv")

    df = pd.read_csv(source, low_memory=False)

    # Converter anos de programação para valores numéricos
    df["YearsCode"] = df["YearsCode"].replace({
        "Less than 1 year": 0.5,
        "More than 50 years": 51
    })

    df["YearsCode"] = pd.to_numeric(
        df["YearsCode"], errors="coerce"
    )

    # Converter experiência profissional para valores numéricos
    df["WorkExp"] = pd.to_numeric(
        df["WorkExp"], errors="coerce"
    )

    # Padronizar campos de texto
    text_columns = [
        "Role",
        "Country",
        "LanguagesHaveWorkedWith",
        "DatabasesHaveWorkedWith",
        "WebFrameworkHaveWorkedWith",
        "CloudPlatHaveWorkedWith",
        "DevIDEHaveWorkedWith",
    ]

    for column in text_columns:
        df[column] = df[column].apply(
            lambda value: value.strip()
            if isinstance(value, str) else value
        )

    destination.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(destination, index=False)

    return MaterializeResult(
        metadata={
            "Registros transformados": len(df),
            "Anos de programação ausentes": int(df["YearsCode"].isna().sum()),
            "Experiência profissional ausente": int(df["WorkExp"].isna().sum()),
            "Arquivo gerado": MetadataValue.path(str(destination)),
        }
    )