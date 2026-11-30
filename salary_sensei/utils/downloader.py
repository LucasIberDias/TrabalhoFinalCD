from pathlib import Path
import requests
import csv
import io


def download_survey():
    url = (
        "https://media.githubusercontent.com/media/"
        "StackExchange/Survey/main/packages/archive/2026/"
        "survey_results_public.csv"
    )

    destination = Path("data/raw/survey_results_public.csv")
    destination.parent.mkdir(parents=True, exist_ok=True)

    response = requests.get(url, timeout=300)
    response.raise_for_status()

    content = response.content

    # Verifica se recebemos um ponteiro Git LFS
    if content.startswith(b"version https://git-lfs"):
        raise ValueError("O servidor retornou um ponteiro Git LFS.")

    # Verifica o cabeçalho real do CSV
    text = content[:4096].decode("utf-8-sig")
    reader = csv.reader(io.StringIO(text))
    header = next(reader, [])

    if not header or header[0].strip().strip('"') != "ResponseId":
        preview = content[:200].decode("utf-8", errors="replace")
        raise ValueError(
            f"Arquivo recebido não é o CSV esperado. "
            f"Conteúdo inicial: {preview}"
        )

    destination.write_bytes(content)

    return destination