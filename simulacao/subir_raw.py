"""
Envia para o bucket raw os arquivos diários gerados por simular.py, um dia por vez,
e cadastra (ou reativa) códigos de ocupação no RDS quando necessário.

A ordem é DRUG e OUTC antes da DEMO, porque a chegada da DEMO é o evento que dispara o pipeline.

Uso (a partir da raiz do projeto):
    python simulacao/subir_raw.py 20260901 20260902      # sobe os dias informados
    python simulacao/subir_raw.py cadastrar-hp           # ativa o código HP em dim_occupation (avulso)

Na data DATA_CADASTRO_HP, o código HP é cadastrado automaticamente antes de os arquivos do dia subirem.
O envio começa às HORA_INICIO e segue com INTERVALO_MINUTOS entre um dia e outro.
"""

import os
import sys
import time
from datetime import datetime
from pathlib import Path

import boto3
import psycopg2
from dotenv import load_dotenv

load_dotenv()

PASTA_SIMULACAO = Path(__file__).resolve().parent
ORIGEM = PASTA_SIMULACAO / "faers_simulacao"
BUCKET_RAW = "infnet-faers-raw"
REGION = "us-east-1"
ORDEM = ["drug", "outc", "demo"]
DATA_CADASTRO_HP = "20260903"  # o código HP é cadastrado antes de subir este dia
HORA_INICIO = "18:00"          # o envio só começa nesse horário
INTERVALO_MINUTOS = 20         # intervalo entre os dias enviados

s3 = boto3.client("s3", region_name=REGION)


def conectar_banco():
    """Abre a conexão com o RDS usando as variáveis DB_* do arquivo .env."""
    return psycopg2.connect(
        host=os.environ["DB_HOST"],
        port=os.environ.get("DB_PORT", "5432"),
        dbname=os.environ["DB_NAME"],
        user=os.environ["DB_USER"],
        password=os.environ["DB_PASSWORD"],
    )


def cadastrar_codigo_ocupacao(occp_cod, descricao):
    """Insere o código em dim_occupation ou, se já existir, marca como ativo. Pode rodar várias vezes."""
    sql = """
        INSERT INTO faers_infnet.dim_occupation (occp_cod, description, is_active)
        VALUES (%s, %s, true)
        ON CONFLICT (occp_cod) DO UPDATE SET is_active = true
    """
    conn = conectar_banco()
    try:
        with conn, conn.cursor() as cur:
            cur.execute(sql, (occp_cod, descricao))
    finally:
        conn.close()
    print(f"código {occp_cod} ativo em dim_occupation")


def arquivo_do_dia(tabela, data):
    """Devolve o único arquivo da tabela no dia (AAAAMMDD) dentro da pasta simulada."""
    ano, mes, dia = data[:4], data[4:6], data[6:8]
    pasta = ORIGEM / tabela / f"year={ano}" / f"month={mes}" / f"day={dia}"
    arquivos = list(pasta.glob("*.txt"))
    if len(arquivos) != 1:
        raise FileNotFoundError(f"Esperado 1 arquivo em {pasta}, encontrados {len(arquivos)}")
    return arquivos[0]


def subir_dia(data):
    """Envia as três tabelas do dia para o raw, na ordem definida em ORDEM."""
    for tabela in ORDEM:
        origem = arquivo_do_dia(tabela, data)
        chave = f"{tabela}/year={data[:4]}/month={data[4:6]}/day={data[6:8]}/{origem.name}"
        s3.upload_file(str(origem), BUCKET_RAW, chave)
        print(f"enviado: s3://{BUCKET_RAW}/{chave}")


def aguardar_ate(hora):
    """Espera até o horário HH:MM do dia de hoje, se ainda não tiver chegado."""
    alvo = datetime.combine(datetime.now().date(), datetime.strptime(hora, "%H:%M").time())
    espera = (alvo - datetime.now()).total_seconds()
    if espera > 0:
        print(f"aguardando até {hora}...")
        time.sleep(espera)


if __name__ == "__main__":
    if len(sys.argv) < 2:
        sys.exit("Informe uma data (AAAAMMDD) ou o comando cadastrar-hp.")
    if sys.argv[1] == "cadastrar-hp":
        cadastrar_codigo_ocupacao("HP", "Health-Professional")
    else:
        datas = sys.argv[1:]
        aguardar_ate(HORA_INICIO)
        for i, data in enumerate(datas):
            print(f"{datetime.now():%H:%M:%S} subindo {data}")
            if data == DATA_CADASTRO_HP:
                cadastrar_codigo_ocupacao("HP", "Health-Professional")
            subir_dia(data)
            if i < len(datas) - 1:
                time.sleep(INTERVALO_MINUTOS * 60)
