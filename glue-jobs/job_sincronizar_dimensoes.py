# Job Glue (Spark, dentro da VPC): sincronizar dimensões.
#
# Fluxo:
# 1. Lê as 3 tabelas de dimensão do PostgreSQL pela conexão JDBC do Glue.
# 2. Calcula uma impressão digital (hash SHA-256) do conteúdo completo de cada tabela.
# 3. Compara com o hash guardado no arquivo de status da execução anterior.
# 4. Só regrava (sobrescrevendo) as tabelas que mudaram, atualizando o Data Catalog.
# 5. Grava o arquivo de status, lido depois pela máquina de estados.
#
# Idempotência: o status é gravado por último. Se o job falhar no meio, o status
# anterior continua valendo e a próxima execução regrava o que ficou pendente.


import hashlib
import json
import sys
from datetime import datetime, timezone

import boto3
from awsglue.context import GlueContext
from awsglue.dynamicframe import DynamicFrame
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from botocore.exceptions import ClientError
from pyspark.context import SparkContext
from pyspark.sql import functions as F

# ---------- Parâmetros ----------
CONNECTION_NAME = "Jdbc connection"
DB_SCHEMA = "faers_infnet"
BUCKET = "infnet-faers-refined"
PREFIX = "faers-dimension"
CATALOG_DB = "faers_refined_db"
STATUS_KEY = f"{PREFIX}/_status/dimension_status.json"
REGION = "us-east-1"

# tabela -> coluna-chave (usada para ordenar antes do hash)
TABLES = {
    "dim_outcome": "outc_cod",
    "dim_occupation": "occp_cod",
    "dim_drug_role": "role_cod",
}

NULL_MARKER = "␀"   # representa nulos no hash (diferente de string vazia)
FIELD_SEP = "␟"     # separador de campos no hash

# ---------- Inicialização ----------
args = getResolvedOptions(sys.argv, ["JOB_NAME"])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
spark.conf.set("spark.sql.session.timeZone", "UTC")   # timestamps sempre iguais no hash
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

s3 = boto3.client("s3", region_name=REGION)


def read_dimension(table: str):
    # Lê a tabela do PostgreSQL pela conexão do Glue e devolve um DataFrame.
    dyf = glueContext.create_dynamic_frame.from_options(
        connection_type="postgresql",
        connection_options={
            "useConnectionProperties": "true",
            "dbtable": f"{DB_SCHEMA}.{table}",
            "connectionName": CONNECTION_NAME,
        },
        transformation_ctx=f"read_{table}",
    )
    return dyf.toDF()


def fingerprint(df, key_column: str) -> dict:
    # Hash do conteúdo completo + métricas simples. As tabelas são pequenas: o cálculo é feito no driver.
    columns = sorted(df.columns)   # ordem fixa das colunas, independente do banco
    row_strings = df.select(
        F.col(key_column).alias("_key"),
        F.concat_ws(
            FIELD_SEP,
            *[F.coalesce(F.col(c).cast("string"), F.lit(NULL_MARKER)) for c in columns],
        ).alias("_row"),
    ).orderBy("_key").collect()

    digest = hashlib.sha256()
    for row in row_strings:
        digest.update(row["_row"].encode("utf-8"))
        digest.update(b"\n")

    max_updated = df.agg(F.max("updated_at").cast("string").alias("m")).collect()[0]["m"]
    return {
        "hash": digest.hexdigest(),
        "row_count": len(row_strings),
        "max_updated_at": max_updated,
    }


def read_previous_status():
    # Devolve o status da execução anterior, ou None se ainda não existir.
    try:
        obj = s3.get_object(Bucket=BUCKET, Key=STATUS_KEY)
        return json.loads(obj["Body"].read())
    except ClientError as err:
        if err.response["Error"]["Code"] in ("NoSuchKey", "404"):
            return None
        raise


def overwrite_table(df, table: str) -> None:
    # Sobrescreve a cópia no S3 e atualiza a tabela no Data Catalog.
    path = f"s3://{BUCKET}/{PREFIX}/{table}/"
    glueContext.purge_s3_path(path, {"retentionPeriod": 0})   # remove os arquivos antigos

    dyf = DynamicFrame.fromDF(df.coalesce(1), glueContext, table)
    sink = glueContext.getSink(
        path=path,
        connection_type="s3",
        updateBehavior="UPDATE_IN_DATABASE",
        partitionKeys=[],
        enableUpdateCatalog=True,
        transformation_ctx=f"write_{table}",
    )
    sink.setCatalogInfo(catalogDatabase=CATALOG_DB, catalogTableName=table)
    sink.setFormat("glueparquet", compression="snappy")
    sink.writeFrame(dyf)


# ---------- Execução ----------
previous = read_previous_status()
previous_tables = (previous or {}).get("tables", {})

status_tables = {}
for table, key_column in TABLES.items():
    df = read_dimension(table).cache()
    info = fingerprint(df, key_column)

    if info["row_count"] == 0:
        # Dimensão vazia é erro de dados, não falha temporária: o job deve falhar.
        raise ValueError(f"A dimensão {DB_SCHEMA}.{table} está vazia")

    previous_hash = previous_tables.get(table, {}).get("hash")
    info["changed"] = previous_hash != info["hash"]

    if info["changed"]:
        overwrite_table(df, table)

    print(f"[sincronizar_dimensoes] {table}: linhas={info['row_count']} "
          f"max_updated_at={info['max_updated_at']} mudou={info['changed']}")
    status_tables[table] = info
    df.unpersist()

status = {
    "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    "first_run": previous is None,
    "any_changed": any(t["changed"] for t in status_tables.values()),
    "tables": status_tables,
}
s3.put_object(
    Bucket=BUCKET,
    Key=STATUS_KEY,
    Body=json.dumps(status, indent=2).encode("utf-8"),
    ContentType="application/json",
)
print(f"[sincronizar_dimensoes] status gravado em s3://{BUCKET}/{STATUS_KEY} "
      f"any_changed={status['any_changed']}")

job.commit()
