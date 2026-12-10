# Job Glue (Python shell, fora da VPC): raw -> trusted + quarentena.
#
# Parâmetro: --fda_date AAAAMMDD (data do lote, passada pela máquina de estados)
#
# Fluxo:
#  1. Lê os arquivos DEMO, DRUG e OUTC do dia na raw (tudo como texto).
#  2. Lê as dimensões ativas (is_active = true) da cópia no refined.
#  3. Limpa (espaços e \r nas pontas; vazio vira nulo) e converte os tipos.
#  4. Deduplica por caseid, mantendo a maior caseversion.
#  5. Valida occp_cod, role_cod e outc_cod contra as dimensões. Código vazio = não
#     informado (válido). Código preenchido e não cadastrado: o caso inteiro vai
#     para a quarentena.
#  6. Grava a trusted em Parquet (faers_trusted_db), sobrescrevendo só a partição do dia.
#  7. Copia as LINHAS ORIGINAIS dos casos retidos para a quarentena (mesma estrutura
#     da raw). Se não houver casos retidos, apaga os arquivos de quarentena do dia.
#  8. Grava o resumo em summary/AAAAMMDD.json no bucket da quarentena.
#  9. Confere: casos lidos = trusted + quarentena + descartados na deduplicação.
#
# Idempotente: rodar de novo com a mesma data regrava a partição, a quarentena e o
# resumo do dia. É assim que o reprocessamento funciona depois que um código é
# cadastrado: o job roda de novo a partir da raw, com a mesma data.

import json
import sys
from datetime import datetime, timezone

import awswrangler as wr
import boto3
import pandas as pd
from awsglue.utils import getResolvedOptions

# ---------- Parâmetros ----------
RAW_BUCKET = "infnet-faers-raw"
TRUSTED_BUCKET = "infnet-faers-trusted"          # CONFIRMAR o nome
QUARANTINE_BUCKET = "infnet-faers-quarantine"    # CONFIRMAR o nome
REFINED_BUCKET = "infnet-faers-refined"
DIMENSION_PREFIX = "faers-dimension"
TRUSTED_DB = "faers_trusted_db"
REGION = "us-east-1"
SEP = "$"
ENCODING = "latin-1"

TABLES = ["demo", "drug", "outc"]

# campo validado em cada tabela -> (tabela de dimensão, coluna de código)
VALIDATIONS = {
    "demo": ("occp_cod", "dim_occupation"),
    "drug": ("role_cod", "dim_drug_role"),
    "outc": ("outc_cod", "dim_outcome"),
}

# Tipos (o que não está listado continua texto)
INT_COLUMNS = {
    "demo": ["primaryid", "caseid", "caseversion"],
    "drug": ["primaryid", "caseid", "drug_seq", "val_vbm"],
    "outc": ["primaryid", "caseid"],
}
DECIMAL_COLUMNS = {
    "demo": ["age", "wt"],
    "drug": ["cum_dose_chr", "dose_amt"],
    "outc": [],
}
DATE_COLUMNS = {
    "demo": ["event_dt", "mfr_dt", "init_fda_dt", "fda_dt", "rept_dt"],
    "drug": ["exp_dt"],
    "outc": [],
}

s3 = boto3.client("s3", region_name=REGION)


# ---------- Leitura ----------
def partition_prefix(table, fda_date):
    return f"{table}/year={fda_date[:4]}/month={fda_date[4:6]}/day={fda_date[6:8]}/"


def find_raw_file(table, fda_date):
    # Devolve a chave do único arquivo .txt da partição do dia na raw.
    prefix = partition_prefix(table, fda_date)
    resp = s3.list_objects_v2(Bucket=RAW_BUCKET, Prefix=prefix)
    keys = [o["Key"] for o in resp.get("Contents", []) if o["Key"].endswith(".txt")]
    if len(keys) != 1:
        raise FileNotFoundError(
            f"Esperado 1 arquivo em s3://{RAW_BUCKET}/{prefix}, encontrados {len(keys)}")
    return keys[0]


def parse_lines(raw_bytes):
    # Separa o arquivo em cabeçalho + linhas originais e monta um DataFrame de texto
    # alinhado com as linhas (a linha i do DataFrame é a linha original i).
    lines = raw_bytes.splitlines(keepends=True)
    header_line, data_lines = lines[0], [l for l in lines[1:] if l.strip()]

    columns = header_line.decode(ENCODING).rstrip("\r\n").split(SEP)
    if columns and columns[-1] == "":          # o "$" no fim da linha gera um nome vazio
        columns = columns[:-1]
    n = len(columns)

    rows = []
    for line in data_lines:
        fields = line.decode(ENCODING).rstrip("\r\n").split(SEP)[:n]
        fields += [""] * (n - len(fields))
        rows.append(fields)

    df = pd.DataFrame(rows, columns=columns, dtype=object)
    return header_line, data_lines, df


def read_active_codes(dimension, code_column):
    path = f"s3://{REFINED_BUCKET}/{DIMENSION_PREFIX}/{dimension}/"
    dim = wr.s3.read_parquet(path=path)
    active = dim[dim["is_active"] == True]  # noqa: E712
    return set(active[code_column].astype(str).str.strip())


# ---------- Tratamento ----------
def clean_text(df):
    # Tira espaços (e \r) das pontas e transforma texto vazio em nulo.
    for col in df.columns:
        df[col] = df[col].map(lambda v: None if v is None or str(v).strip() == "" else str(v).strip())
    return df


def to_date(series):
    # Só datas completas (8 dígitos) viram data; parciais ou inválidas ficam nulas.
    complete = series.where(series.str.len() == 8)
    dates = pd.to_datetime(complete, format="%Y%m%d", errors="coerce")
    return pd.Series([d.date() if not pd.isna(d) else None for d in dates], index=series.index, dtype=object)


def convert_types(df, table, fda_date):
    for col in INT_COLUMNS[table]:
        df[col] = pd.to_numeric(df[col], errors="coerce").astype("Int64")
    for col in DECIMAL_COLUMNS[table]:
        df[col] = pd.to_numeric(df[col], errors="coerce").astype("float64")
    for col in DATE_COLUMNS[table]:
        df[col] = to_date(df[col])
    if table == "demo":
        # fda_dt parcial ou inválida assume a data do lote (decisão do projeto)
        lot_date = datetime.strptime(fda_date, "%Y%m%d").date()
        df["fda_dt"] = df["fda_dt"].map(lambda d: lot_date if pd.isna(d) else d)
    return df


def add_partition_columns(df, fda_date):
    df["year"], df["month"], df["day"] = fda_date[:4], fda_date[4:6], fda_date[6:8]
    return df


# ---------- Gravação ----------
def catalog_types(df, table):
    # Tipos explícitos para o catálogo: evita erro quando uma coluna vem toda nula no dia.
    types = {}
    for col in df.columns:
        if col in INT_COLUMNS[table]:
            types[col] = "bigint"
        elif col in DECIMAL_COLUMNS[table]:
            types[col] = "double"
        elif col in DATE_COLUMNS[table]:
            types[col] = "date"
        else:
            types[col] = "string"
    return types


def write_trusted(df, table, fda_date):
    path = f"s3://{TRUSTED_BUCKET}/{table}/"
    if df.empty:
        # nada válido no dia: limpa a partição para não sobrar dado antigo
        wr.s3.delete_objects(path=f"s3://{TRUSTED_BUCKET}/{partition_prefix(table, fda_date)}")
        return
    wr.s3.to_parquet(
        df=add_partition_columns(df.copy(), fda_date),
        path=path,
        dataset=True,
        mode="overwrite_partitions",
        partition_cols=["year", "month", "day"],
        database=TRUSTED_DB,
        table=table,
        dtype=catalog_types(df, table),
        compression="snappy",
    )


def write_quarantine(table, fda_date, raw_key, header_line, lines):
    key = partition_prefix(table, fda_date) + raw_key.rsplit("/", 1)[-1]
    if lines:
        s3.put_object(Bucket=QUARANTINE_BUCKET, Key=key, Body=header_line + b"".join(lines))
    else:
        s3.delete_object(Bucket=QUARANTINE_BUCKET, Key=key)   # não falha se não existir


def write_summary(fda_date, summary):
    s3.put_object(
        Bucket=QUARANTINE_BUCKET,
        Key=f"summary/{fda_date}.json",
        Body=json.dumps(summary, indent=2, ensure_ascii=False).encode("utf-8"),
        ContentType="application/json",
    )


# ---------- Processamento (sem acesso à AWS: testável localmente) ----------
def process(raw, active_codes, fda_date):
    # raw: {tabela: (header_line, data_lines, df_texto)}
    # active_codes: {tabela: set de códigos ativos da dimensão correspondente}
    frames, line_index = {}, {}
    for table in TABLES:
        _, _, df = raw[table]
        df = clean_text(df.copy())
        df["_line"] = range(len(df))            # posição da linha original
        frames[table] = convert_types(df, table, fda_date)

    # Deduplicação: por caseid, fica a maior caseversion
    demo = frames["demo"]
    cases_read = len(demo)
    demo = demo.sort_values("caseversion", ascending=False, na_position="last")
    kept = demo.drop_duplicates(subset="caseid", keep="first")
    dropped_ids = set(demo["primaryid"]) - set(kept["primaryid"])
    frames["demo"] = kept.sort_values("_line")
    for table in ("drug", "outc"):
        frames[table] = frames[table][~frames[table]["primaryid"].isin(dropped_ids)]

    # Validação: código preenchido e não cadastrado -> caso inteiro para a quarentena
    quarantined_ids, retained_codes = set(), {}
    for table, (code_col, _) in VALIDATIONS.items():
        df = frames[table]
        invalid = df[df[code_col].notna() & ~df[code_col].isin(active_codes[table])]
        quarantined_ids |= set(invalid["primaryid"])
        if not invalid.empty:
            per_code = invalid.groupby(code_col)["primaryid"].nunique()
            retained_codes[code_col] = {str(k): int(v) for k, v in per_code.items()}

    result = {"trusted": {}, "quarantine_lines": {}, "counts": {}}
    for table in TABLES:
        df = frames[table]
        is_q = df["primaryid"].isin(quarantined_ids)
        result["trusted"][table] = df[~is_q].drop(columns="_line").reset_index(drop=True)
        _, data_lines, _ = raw[table]
        result["quarantine_lines"][table] = [data_lines[i] for i in df.loc[is_q, "_line"]]
        result["counts"][table] = {"trusted_rows": int((~is_q).sum()), "quarantine_rows": int(is_q.sum())}

    cases_trusted = len(result["trusted"]["demo"])
    cases_quarantined = len(quarantined_ids)
    if cases_read != cases_trusted + cases_quarantined + len(dropped_ids):
        raise ValueError(
            f"Conferência falhou: lidos={cases_read}, trusted={cases_trusted}, "
            f"quarentena={cases_quarantined}, deduplicados={len(dropped_ids)}")

    result["summary"] = {
        "fda_date": fda_date,
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "cases_read": cases_read,
        "cases_dropped_dedup": len(dropped_ids),
        "cases_trusted": cases_trusted,
        "cases_quarantined": cases_quarantined,
        "has_quarantine": cases_quarantined > 0,
        "retained_codes": retained_codes,
        "rows": result["counts"],
    }
    return result


# ---------- Execução ----------
def main():
    args = getResolvedOptions(sys.argv, ["fda_date"])
    fda_date = args["fda_date"]
    datetime.strptime(fda_date, "%Y%m%d")   # falha cedo se a data vier errada

    raw, raw_keys = {}, {}
    for table in TABLES:
        key = find_raw_file(table, fda_date)
        body = s3.get_object(Bucket=RAW_BUCKET, Key=key)["Body"].read()
        raw[table] = parse_lines(body)
        raw_keys[table] = key

    active_codes = {
        table: read_active_codes(dimension, code_col)
        for table, (code_col, dimension) in VALIDATIONS.items()
    }

    result = process(raw, active_codes, fda_date)

    for table in TABLES:
        write_trusted(result["trusted"][table], table, fda_date)
        header_line, _, _ = raw[table]
        write_quarantine(table, fda_date, raw_keys[table], header_line,
                         result["quarantine_lines"][table])

    summary = result["summary"]
    summary["source_files"] = {t: f"s3://{RAW_BUCKET}/{k}" for t, k in raw_keys.items()}
    write_summary(fda_date, summary)

    print(f"[trusted] {fda_date}: lidos={summary['cases_read']} trusted={summary['cases_trusted']} "
          f"quarentena={summary['cases_quarantined']} códigos retidos={summary['retained_codes']}")


if __name__ == "__main__":
    main()
