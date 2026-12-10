# Job Glue (Python shell, fora da VPC): produto who_notifies (refined).
#
# Pergunta de negócio: qual a proporção de relatos por tipo de notificador, e a gravidade
# muda conforme quem notifica?
#
# Parâmetro: --fda_date AAAAMMDD (data do lote).
#
# Cada desfecho distinto de um caso conta uma vez; casos sem desfecho ficam fora. Ocupação
# vazia vira "Não informado". A partição do dia guarda só as contagens do dia, e o acumulado
# é feito na consulta, somando contagens (nunca proporções).
#
# Cada linha traz o dia, a ocupação, o desfecho com a gravidade, o número de desfechos, a
# proporção dentro da ocupação no dia e o total de casos da ocupação no dia.
#
# Idempotente: sobrescreve só a partição do dia. O reprocessamento de um dia (depois que um
# código sai da quarentena) é rodar o job de novo com a mesma data.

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
PRODUCT = "who_notifies"
NOT_INFORMED = "Não informado"

# colunas da saída e seus tipos no catálogo
OUTPUT_TYPES = {
    "fda_date": "date",
    "occupation_code": "string",
    "occupation": "string",
    "outcome_code": "string",
    "outcome": "string",
    "severity_level": "int",
    "outcome_reports": "bigint",
    "share_in_occupation": "double",
    "occupation_cases_day": "bigint",
}


def partition_path(bucket, table, fda_date):
    """Caminho S3 da partição do dia (year=/month=/day=)."""
    return (f"s3://{bucket}/{table}/year={fda_date[:4]}/month={fda_date[4:6]}/"
            f"day={fda_date[6:8]}/")


def read_dimension(name):
    """Lê uma dimensão do refined."""
    return wr.s3.read_parquet(path=f"s3://{REFINED_BUCKET}/{DIMENSION_PREFIX}/{name}/")


# ---------- Cálculo (sem acesso à AWS: testável localmente) ----------
def as_plain_text(df, columns):
    """Converte as colunas para texto comum, com nulos como None."""
    # o awswrangler lê texto como o tipo "string" do pandas, que não aceita None em algumas
    # operações (map/where) nas versões do Glue
    df = df.copy()
    for col in columns:
        df[col] = [None if pd.isna(v) else str(v) for v in df[col]]
    return df


def build_who_notifies(demo, outc, dim_occupation, dim_outcome, fda_date):
    """Conta os desfechos por ocupação e gravidade no dia e calcula a proporção dentro de cada ocupação."""
    # demo: primaryid, occp_cod · outc: primaryid, outc_cod
    demo = as_plain_text(demo[["primaryid", "occp_cod"]], ["occp_cod"])
    outc = as_plain_text(outc[["primaryid", "outc_cod"]], ["outc_cod"])
    dim_occupation = as_plain_text(dim_occupation, ["occp_cod", "description"])
    dim_outcome = as_plain_text(dim_outcome, ["outc_cod", "description"])

    # total de casos por ocupação no dia, com ou sem desfecho
    cases_day = (demo.assign(_occ=demo["occp_cod"].fillna("\u0000"))
                 .groupby("_occ")["primaryid"].nunique().rename("occupation_cases_day"))

    # cada desfecho distinto do caso conta uma vez; casos sem desfecho ficam fora
    pairs = (outc[["primaryid", "outc_cod"]].dropna().drop_duplicates()
             .merge(demo, on="primaryid", how="inner"))
    pairs["_occ"] = pairs["occp_cod"].fillna("\u0000")

    # contagem por ocupação e desfecho, proporção dentro da ocupação e total de casos do dia
    counts = (pairs.groupby(["_occ", "outc_cod"]).size()
              .rename("outcome_reports").reset_index())
    counts["share_in_occupation"] = (
        counts["outcome_reports"] / counts.groupby("_occ")["outcome_reports"].transform("sum"))
    counts = counts.merge(cases_day, left_on="_occ", right_index=True, how="left")

    # descrições e gravidade vindas das dimensões
    occ_desc = dict(zip(dim_occupation["occp_cod"], dim_occupation["description"]))
    out_desc = dict(zip(dim_outcome["outc_cod"], dim_outcome["description"]))
    out_sev = dict(zip(dim_outcome["outc_cod"], dim_outcome["severity_level"]))

    counts["occupation_code"] = counts["_occ"].map(lambda c: None if c == "\u0000" else c)
    counts["occupation"] = counts["occupation_code"].map(
        lambda c: NOT_INFORMED if pd.isna(c) else occ_desc.get(c, c))
    counts["outcome_code"] = counts["outc_cod"]
    counts["outcome"] = counts["outc_cod"].map(lambda c: out_desc.get(c, c))
    counts["severity_level"] = counts["outc_cod"].map(out_sev).astype("Int32")
    counts["fda_date"] = datetime.strptime(fda_date, "%Y%m%d").date()

    # ordena e ajusta os tipos das colunas numéricas
    result = counts[list(OUTPUT_TYPES)].sort_values(
        ["occupation", "severity_level"], ascending=[True, False]).reset_index(drop=True)
    result["outcome_reports"] = result["outcome_reports"].astype("int64")
    result["occupation_cases_day"] = result["occupation_cases_day"].astype("int64")
    return result


# ---------- Execução ----------
def main():
    """Lê trusted e dimensões do dia, calcula o produto e grava a partição no refined."""
    fda_date = getResolvedOptions(sys.argv, ["fda_date"])["fda_date"]
    datetime.strptime(fda_date, "%Y%m%d")   # falha cedo se a data vier errada

    demo = wr.s3.read_parquet(path=partition_path(TRUSTED_BUCKET, "demo", fda_date),
                              columns=["primaryid", "occp_cod"])
    outc = wr.s3.read_parquet(path=partition_path(TRUSTED_BUCKET, "outc", fda_date),
                              columns=["primaryid", "outc_cod"])

    result = build_who_notifies(demo, outc, read_dimension("dim_occupation"),
                                read_dimension("dim_outcome"), fda_date)

    if result.empty:
        # nenhum desfecho no dia: limpa a partição para não sobrar dado antigo
        wr.s3.delete_objects(path=partition_path(REFINED_BUCKET, PRODUCT, fda_date))
        print(f"[{PRODUCT}] {fda_date}: nenhum desfecho no dia; partição limpa")
        return

    # grava a partição do dia no refined e registra no catálogo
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
          f"{int(result['outcome_reports'].sum())} desfechos contados")


if __name__ == "__main__":
    main()
