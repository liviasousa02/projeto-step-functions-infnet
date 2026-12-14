import json
import boto3

s3 = boto3.client("s3")
QUARANTINE = "infnet-faers-quarantine"
REFINED = "infnet-faers-refined"
STATUS_KEY = "faers-dimension/_status/dimension_status.json"
MARCO_KEY = "faers-dimension/_status/ultimo_reprocessamento.json"


def ler_json(bucket, key):
    try:
        return json.loads(s3.get_object(Bucket=bucket, Key=key)["Body"].read())
    except s3.exceptions.NoSuchKey:
        return None


def lambda_handler(event, context):
    dias = set()
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=QUARANTINE, Prefix="demo/"):
        for obj in page.get("Contents", []):
            # demo/year=AAAA/month=MM/day=DD/arquivo.txt
            partes = obj["Key"].split("/")
            ano = partes[1].split("=")[1]
            mes = partes[2].split("=")[1]
            dia = partes[3].split("=")[1]
            dias.add(f"{ano}{mes}{dia}")

    status = ler_json(REFINED, STATUS_KEY)
    hashes_atuais = {t: v["hash"] for t, v in status["tables"].items()}
    marco = ler_json(REFINED, MARCO_KEY) or {}

    return {
        "dias": sorted(dias),
        "tem_casos": len(dias) > 0,
        "any_changed": hashes_atuais != marco.get("hashes"),
    }