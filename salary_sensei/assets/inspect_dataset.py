import pandas as pd
from dagster import asset, MaterializeResult

@asset(deps=["collect_salary_data"])
def inspect_salary_dataset() -> MaterializeResult:

    file_path = "data/raw/survey_results_public.csv"

    df = pd.read_csv(file_path, low_memory=False)

    brazil = df[df["Country"] == "Brazil"]

    valid_salary = df["ConvertedCompYearly"].notna()

    return MaterializeResult(
        metadata={
            "Total de respostas": len(df),
            "Respostas do Brasil": len(brazil),
            "Respostas com remuneração": int(valid_salary.sum()),
            "Remuneração ausente": int(
                df["ConvertedCompYearly"].isna().sum()
            ),
            "Cargos diferentes": int(df["Role"].nunique()),
            "Países diferentes": int(df["Country"].nunique()),
        }
    )