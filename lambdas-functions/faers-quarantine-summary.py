import json
import boto3

s3 = boto3.client("s3")
QUARANTINE = "infnet-faers-quarantine"
TABELA_POR_COLUNA = {"occp_cod": "DEMO", "role_cod": "DRUG", "outc_cod": "OUTC"}


def lambda_handler(event, context):
    data = event["fda_date"]
    try:
        obj = s3.get_object(Bucket=QUARANTINE, Key=f"summary/{data}.json")
    except s3.exceptions.NoSuchKey:
        return {"tem_retidos": False, "mensagem": ""}

    resumo = json.loads(obj["Body"].read())
    if not resumo.get("has_quarantine"):
        return {"tem_retidos": False, "mensagem": ""}

    linhas = []
    for coluna, codigos in resumo["retained_codes"].items():
        tabela = TABELA_POR_COLUNA.get(coluna, coluna)
        for codigo, casos in codigos.items():
            linhas.append(f"- código {codigo} em {tabela} (coluna {coluna}): {casos} caso(s)")

    mensagem = (
        f"Lote {data}: {resumo['cases_quarantined']} caso(s) enviados para a quarentena.\n"
        "Códigos não cadastrados:\n" + "\n".join(linhas)
    )
    return {"tem_retidos": True, "mensagem": mensagem}