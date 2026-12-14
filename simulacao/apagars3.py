"""
Apaga todos os objetos dos buckets do pipeline FAERS. Os buckets e o catálogo do Glue permanecem.

Por padrão, só mostra a contagem de objetos de cada bucket. Para apagar, use --executar.

Uso (a partir da raiz do projeto):
    python simulacao/apagar_tudo.py                 # simulação
    python simulacao/apagar_tudo.py --executar      # apaga
"""

import sys

import boto3
from dotenv import load_dotenv

load_dotenv()
REGION = "us-east-1"
BUCKETS = [
    "infnet-faers-raw",
    "infnet-faers-trusted",
    "infnet-faers-quarantine",
    "infnet-faers-refined",
]

s3 = boto3.client("s3", region_name=REGION)


def listar_chaves(bucket):
    """Lista todas as chaves do bucket."""
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket):
        for obj in page.get("Contents", []):
            yield obj["Key"]


def apagar_chaves(bucket, chaves):
    """Apaga as chaves em lotes de até 1000, limite do delete_objects."""
    for i in range(0, len(chaves), 1000):
        lote = [{"Key": k} for k in chaves[i:i + 1000]]
        s3.delete_objects(Bucket=bucket, Delete={"Objects": lote, "Quiet": True})


def main():
    executar = "--executar" in sys.argv

    for bucket in BUCKETS:
        chaves = list(listar_chaves(bucket))
        print(f"s3://{bucket}: {len(chaves)} objeto(s)")
        if executar and chaves:
            apagar_chaves(bucket, chaves)

    if executar:
        print("Exclusão concluída.")
    else:
        print("Simulação: nada foi apagado. Rode com --executar para apagar.")


if __name__ == "__main__":
    main()