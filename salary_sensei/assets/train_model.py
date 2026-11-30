import pandas as pd
import numpy as np
import joblib

from pathlib import Path
from dagster import asset, AssetKey, MaterializeResult
from sklearn.feature_extraction import DictVectorizer
from sklearn.ensemble import RandomForestRegressor
from sklearn.model_selection import train_test_split
from sklearn.metrics import mean_absolute_error, r2_score


@asset(deps=[AssetKey("transform_salary_dataset")])
def train_salary_model() -> MaterializeResult:
    source = Path("data/processed/salary_dataset_transformed.csv")
    destination = Path("models/salary_model.joblib")

    df = pd.read_csv(source, low_memory=False)

    numeric_columns = ["YearsCode", "WorkExp"]
    category_columns = ["Role", "Country"]

    technology_columns = {
        "LanguagesHaveWorkedWith": "language",
        "DatabasesHaveWorkedWith": "database",
        "WebFrameworkHaveWorkedWith": "framework",
        "CloudPlatHaveWorkedWith": "cloud",
        "DevIDEHaveWorkedWith": "ide",
    }

    # Preencher valores numéricos ausentes com a mediana
    for column in numeric_columns:
        df[column] = pd.to_numeric(df[column], errors="coerce")
        df[column] = df[column].fillna(df[column].median())

    # Preencher categorias ausentes
    for column in category_columns:
        df[column] = df[column].fillna("Unknown")

    df = df.dropna(subset=["ConvertedCompYearly"])
    df = df[df["ConvertedCompYearly"] > 0]

    # Construir características para o algoritmo
    records = []

    for _, row in df.iterrows():
        features = {
            "role": str(row["Role"]),
            "country": str(row["Country"]),
            "years_code": float(row["YearsCode"]),
            "work_exp": float(row["WorkExp"]),
        }

        # Cada tecnologia vira uma característica independente
        for column, prefix in technology_columns.items():
            values = row[column]

            if isinstance(values, str):
                for value in values.split(";"):
                    value = value.strip()

                    if value:
                        features[f"{prefix}:{value}"] = 1

        records.append(features)

    target = df["ConvertedCompYearly"].astype(float)

    # Dividir os dados entre treinamento e teste
    X_train, X_test, y_train, y_test = train_test_split(
        records,
        target,
        test_size=0.2,
        random_state=42
    )

    # Transformar características em formato numérico
    vectorizer = DictVectorizer(sparse=True)

    X_train = vectorizer.fit_transform(X_train)
    X_test = vectorizer.transform(X_test)

    # Treinar o modelo
    model = RandomForestRegressor(
        n_estimators=100,
        max_depth=20,
        min_samples_leaf=2,
        random_state=42,
        n_jobs=-1
    )

    model.fit(X_train, np.log1p(y_train))

    # Avaliar as previsões em dólares
    predictions = np.expm1(model.predict(X_test))

    mae = mean_absolute_error(y_test, predictions)
    r2 = r2_score(y_test, predictions)

    # Salvar modelo e transformador
    destination.parent.mkdir(parents=True, exist_ok=True)

    joblib.dump(
        {
            "model": model,
            "vectorizer": vectorizer,
        },
        destination
    )

    return MaterializeResult(
        metadata={
            "Registros utilizados": len(df),
            "Registros de treinamento": len(y_train),
            "Registros de teste": len(y_test),
            "MAE em dólares": round(mae, 2),
            "R²": round(r2, 4),
            "Arquivo do modelo": str(destination),
        }
    )