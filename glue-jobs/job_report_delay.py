# Job Glue (Python shell, fora da VPC): produto report_delay (refined).
#
# Pergunta de negócio: qual a demora entre o evento e o recebimento pela FDA, por fabricante?
#
# Parâmetro: --fda_date AAAAMMDD (data do lote).
#
# A demora é fda_dt menos event_dt, em dias, usando a data de recebimento desta versão do
# caso. Casos sem event_dt (vazio ou parcial) ficam na faixa "no event date", e demoras
# negativas (evento depois do recebimento, um erro de dado) ficam na faixa "negative delay";
# nenhum dos dois entra na soma. Relatos sem fabricante recebem o rótulo "Direct report / no
# manufacturer". Cada linha traz o dia, o fabricante, a faixa, o número de casos e a soma das
# demoras. As faixas somam entre dias, e a média de um período é a soma das demoras dividida
# pelos casos com demora válida.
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
REFINED_DB = "faers_refined_db"
PRODUCT = "report_delay"
NO_MANUFACTURER = "Direct report / no manufacturer"

# (ordem, rótulo, limite superior em dias, inclusive)
DELAY_BUCKETS = [
    (1, "0-7 days", 7),
    (2, "8-30 days", 30),
    (3, "31-90 days", 90),
    (4, "91-365 days", 365),
    (5, "over 365 days", None),
]
NO_EVENT_DATE = (6, "no event date")
NEGATIVE_DELAY = (7, "negative delay")

# colunas da saída e seus tipos no catálogo
OUTPUT_TYPES = {
    "fda_date": "date",
    "manufacturer": "string",
    "delay_bucket": "string",
    "bucket_order": "int",
    "cases": "bigint",
    "delay_days_sum": "bigint",
}


def partition_path(bucket, table, fda_date):
    """Caminho S3 da partição do dia (year=/month=/day=)."""
    return (f"s3://{bucket}/{table}/year={fda_date[:4]}/month={fda_date[4:6]}/"
            f"day={fda_date[6:8]}/")


def normalize_manufacturer(value):
    """Põe o nome do fabricante em maiúsculas e com espaços simples; vazio vira o rótulo de relato direto."""
    if value is None or pd.isna(value):
        return NO_MANUFACTURER
    name = " ".join(str(value).upper().split())
    return name or NO_MANUFACTURER


def classify(delay):
    """Devolve (ordem, rótulo) da faixa de uma demora em dias. Sem data de evento, ou negativa, vai para a faixa própria."""
    if delay is None or pd.isna(delay):
        return NO_EVENT_DATE
    if delay < 0:
        return NEGATIVE_DELAY
    for order, label, upper in DELAY_BUCKETS:
        if upper is None or delay <= upper:
            return order, label
    raise AssertionError("faixa não encontrada")


# ---------- Cálculo (sem acesso à AWS: testável localmente) ----------
def build_report_delay(demo, fda_date):
    """Calcula a demora de cada caso e agrega por fabricante e faixa."""
    df = demo[["primaryid", "mfr_sndr", "event_dt", "fda_dt"]].copy()
    df["manufacturer"] = [normalize_manufacturer(v) for v in df["mfr_sndr"]]

    # demora em dias; fica vazia quando não há event_dt
    event = pd.to_datetime(df["event_dt"], errors="coerce")
    received = pd.to_datetime(df["fda_dt"], errors="coerce")
    df["delay"] = (received - event).dt.days

    buckets = [classify(d) for d in df["delay"]]
    df["bucket_order"] = [b[0] for b in buckets]
    df["delay_bucket"] = [b[1] for b in buckets]
    # a soma só considera demoras válidas (faixas 1 a 5)
    df["valid_delay"] = df["delay"].where(df["bucket_order"] <= len(DELAY_BUCKETS))

    # casos e soma das demoras por fabricante e faixa
    result = (df.groupby(["manufacturer", "bucket_order", "delay_bucket"])
              .agg(cases=("primaryid", "nunique"),
                   delay_days_sum=("valid_delay", lambda s: s.sum() if s.notna().any() else None))
              .reset_index())

    # ajusta os tipos das colunas numéricas
    result["fda_date"] = datetime.strptime(fda_date, "%Y%m%d").date()
    result["cases"] = result["cases"].astype("int64")
    result["bucket_order"] = result["bucket_order"].astype("int32")
    result["delay_days_sum"] = pd.array(
        [None if pd.isna(v) else int(v) for v in result["delay_days_sum"]], dtype="Int64")

    return (result[list(OUTPUT_TYPES)]
            .sort_values(["manufacturer", "bucket_order"])
            .reset_index(drop=True))


# ---------- Execução ----------
def main():
    """Lê a DEMO trusted do dia, calcula as demoras e grava a partição no refined."""
    fda_date = getResolvedOptions(sys.argv, ["fda_date"])["fda_date"]
    datetime.strptime(fda_date, "%Y%m%d")   # falha cedo se a data vier errada

    demo = wr.s3.read_parquet(path=partition_path(TRUSTED_BUCKET, "demo", fda_date),
                              columns=["primaryid", "mfr_sndr", "event_dt", "fda_dt"])

    result = build_report_delay(demo, fda_date)

    if result.empty:
        # nenhum caso no dia: limpa a partição para não sobrar dado antigo
        wr.s3.delete_objects(path=partition_path(REFINED_BUCKET, PRODUCT, fda_date))
        print(f"[{PRODUCT}] {fda_date}: nenhum caso no dia; partição limpa")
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
          f"{result['manufacturer'].nunique()} fabricantes")


if __name__ == "__main__":
    main()
