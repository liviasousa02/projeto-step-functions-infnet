import json
import boto3

s3 = boto3.client("s3")
REFINED = "infnet-faers-refined"
STATUS_KEY = "faers-dimension/_status/dimension_status.json"
MARCO_KEY = "faers-dimension/_status/ultimo_reprocessamento.json"


def lambda_handler(event, context):
    status = json.loads(s3.get_object(Bucket=REFINED, Key=STATUS_KEY)["Body"].read())
    marco = {"hashes": {t: v["hash"] for t, v in status["tables"].items()}}
    s3.put_object(Bucket=REFINED, Key=MARCO_KEY, Body=json.dumps(marco).encode("utf-8"))
    return {"ok": True}