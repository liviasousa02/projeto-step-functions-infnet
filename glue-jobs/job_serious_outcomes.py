# Job Glue (Python shell, fora da VPC): produto serious_outcomes (refined).
#
# Pergunta de negócio: quais medicamentos, como suspeito principal, acumulam mais
# relatos com desfecho grave (óbito, risco de vida, hospitalização), e como isso
# evolui dia a dia?
#
# Parâmetro: --fda_date AAAAMMDD (data do lote)
#
# Regras (decisões do projeto):
#  - Desfechos graves: só DE, LT e HO.
#  - Só o suspeito principal (role_cod = PS).
#  - Medicamento identificado pelo princípio ativo (prod_ai); quando vier vazio,
#    usa o nome do medicamento (drugname).
#  - Cada linha: dia · medicamento · desfecho, com o número de casos distintos.
#  - Todos os medicamentos são guardados; o ranking fica para quem consulta.
#  - Uma partição por dia, só com as contagens do dia.
#
# Ressalva: notificação espontânea não prova causalidade; os números são indícios.
#
# Idempotente: sobrescreve só a partição do dia.

import sys
from datetime import datetime

import awswrangler as wr
import pandas as pd
from awsglue.utils import getResolvedOptions

# ---------- Parâmetros (usar os mesmos nomes de bucket do job trusted) ----------
TRUSTED_BUCKET = "infnet-faers-trusted"
REFINED_BUCKET = "infnet-faers-refined"
DIMENSION_PREFIX = "faers-dimension"
REFINED_DB = "faers_refined_db"
PRODUCT = "serious_outcomes"
SERIOUS_OUTCOMES = ["DE", "LT", "HO"]
PRIMARY_SUSPECT = "PS"

OUTPUT_TYPES = {
    "fda_date": "date",
    "drug_name": "string",
    "outcome_code": "string",
    "outcome": "string",
    "severity_level": "int",
    "serious_cases": "bigint",
    "cases_named_by_drugname": "bigint",
}


def partition_path(bucket, table, fda_date):
    return (f"s3://{bucket}/{table}/year={fda_date[:4]}/month={fda_date[4:6]}/"
            f"day={fda_date[6:8]}/")


def as_plain_text(df, columns):
    # Converte o tipo "string" do pandas para texto comum, com nulos como None
    # (evita erros de versão do pandas no Glue).
    df = df.copy()
    for col in columns:
        df[col] = [None if pd.isna(v) else str(v) for v in df[col]]
    return df


def normalize_name(value):
    # Maiúsculas e espaços simples, para o mesmo medicamento não aparecer duas vezes.
    if value is None:
        return None
    name = " ".join(value.upper().split())
    return name or None


# ---------- Cálculo (sem acesso à AWS: testável localmente) ----------
def build_serious_outcomes(drug, outc, dim_outcome, fda_date):
    drug = as_plain_text(drug[["primaryid", "role_cod", "prod_ai", "drugname"]],
                         ["role_cod", "prod_ai", "drugname"])
    outc = as_plain_text(outc[["primaryid", "outc_cod"]], ["outc_cod"])
    dim_outcome = as_plain_text(dim_outcome, ["outc_cod", "description"])

    # Suspeito principal + nome do medicamento (princípio ativo, senão nome comercial)
    ps = drug[drug["role_cod"] == PRIMARY_SUSPECT].copy()
    ps["prod_ai_norm"] = ps["prod_ai"].map(normalize_name)
    ps["drugname_norm"] = ps["drugname"].map(normalize_name)
    ps["named_by_drugname"] = ps["prod_ai_norm"].isna() & ps["drugname_norm"].notna()
    ps["drug_name"] = ps["prod_ai_norm"].where(ps["prod_ai_norm"].notna(), ps["drugname_norm"])
    ps = ps[ps["drug_name"].notna()]

    # Desfechos graves do caso
    serious = outc[outc["outc_cod"].isin(SERIOUS_OUTCOMES)].drop_duplicates()

    pairs = (ps[["primaryid", "drug_name", "named_by_drugname"]]
             .merge(serious, on="primaryid", how="inner")
             .drop_duplicates(subset=["primaryid", "drug_name", "outc_cod"]))

    if pairs.empty:
        return pd.DataFrame(columns=list(OUTPUT_TYPES))

    counts = (pairs.groupby(["drug_name", "outc_cod"])
              .agg(serious_cases=("primaryid", "nunique"),
                   cases_named_by_drugname=("named_by_drugname", "sum"))
              .reset_index())

    out_desc = dict(zip(dim_outcome["outc_cod"], dim_outcome["description"]))
    out_sev = dict(zip(dim_outcome["outc_cod"], dim_outcome["severity_level"]))
    counts["outcome_code"] = counts["outc_cod"]
    counts["outcome"] = counts["outc_cod"].map(lambda c: out_desc.get(c, c))
    counts["severity_level"] = counts["outc_cod"].map(out_sev).astype("Int32")
    counts["fda_date"] = datetime.strptime(fda_date, "%Y%m%d").date()
    counts["serious_cases"] = counts["serious_cases"].astype("int64")
    counts["cases_named_by_drugname"] = counts["cases_named_by_drugname"].astype("int64")

    return (counts[list(OUTPUT_TYPES)]
            .sort_values(["serious_cases", "drug_name"], ascending=[False, True])
            .reset_index(drop=True))


# ---------- Execução ----------
def main():
    fda_date = getResolvedOptions(sys.argv, ["fda_date"])["fda_date"]
    datetime.strptime(fda_date, "%Y%m%d")   # falha cedo se a data vier errada

    drug = wr.s3.read_parquet(path=partition_path(TRUSTED_BUCKET, "drug", fda_date),
                              columns=["primaryid", "role_cod", "prod_ai", "drugname"])
    outc = wr.s3.read_parquet(path=partition_path(TRUSTED_BUCKET, "outc", fda_date),
                              columns=["primaryid", "outc_cod"])
    dim_outcome = wr.s3.read_parquet(
        path=f"s3://{REFINED_BUCKET}/{DIMENSION_PREFIX}/dim_outcome/")

    result = build_serious_outcomes(drug, outc, dim_outcome, fda_date)

    if result.empty:
        wr.s3.delete_objects(path=partition_path(REFINED_BUCKET, PRODUCT, fda_date))
        print(f"[{PRODUCT}] {fda_date}: nenhum desfecho grave no dia; partição limpa")
        return

    result["year"], result["month"], result["day"] = fda_date[:4], fda_date[4:6], fda_date[6:8]
    wr.s3.to_parquet(
        df=result,
        path=f"s3://{REFINED_BUCKET}/{PRODUCT}/",
        dataset=True,
        mode="overwrite_partitions",
        partition_cols=["year", "month", "day"],
        database=REFINED_DB,
        table=PRODUCT,
        dtype=OUTPUT_TYPES,
        compression="snappy",
    )
    print(f"[{PRODUCT}] {fda_date}: {len(result)} linhas, "
          f"{result['drug_name'].nunique()} medicamentos")


if __name__ == "__main__":
    main()
