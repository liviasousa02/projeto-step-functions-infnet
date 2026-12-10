"""
Recorta as tabelas ASCII do FAERS para um intervalo de datas e confere a integridade entre elas.
"""

from pathlib import Path

import pandas as pd

RAIZ_PROJETO = Path(__file__).resolve().parent.parent
PASTA_SIMULACAO = Path(__file__).resolve().parent

TABELAS = ["DEMO", "DRUG", "REAC", "OUTC", "RPSR", "THER", "INDI"]
CAMPO_DATA = "fda_dt"           # data da DEMO que define o dia de cada caso
CAMPOS_DATA = ["event_dt", "mfr_dt", "init_fda_dt", "fda_dt", "rept_dt"]


def diagnosticar_datas(demo: pd.DataFrame, meses_trimestre: list[str]) -> None:
    """Mostra quantas datas estão vazias ou incompletas e quais casos caem fora do trimestre."""
    diagnostico = pd.DataFrame({
        "vazios": demo[CAMPOS_DATA].isna().sum(),
        "datas_parciais (< 8 digitos)": demo[CAMPOS_DATA].apply(lambda s: (s.dropna().str.len() < 8).sum()),
    })
    print(diagnostico)

    fora_trimestre = demo[~demo[CAMPO_DATA].str[:6].isin(meses_trimestre)]
    print(f"Casos com {CAMPO_DATA} fora do trimestre: {len(fora_trimestre)}")
    print(fora_trimestre)


def filtrar_arquivo(origem: Path, destino: Path, ids: set) -> tuple[int, int]:
    """Copia o cabeçalho e só as linhas cujo primaryid está em `ids`. Devolve (lidas, gravadas)."""
    ids_bytes = {i.encode() for i in ids}
    lidas = gravadas = 0
    with open(origem, "rb") as f_in, open(destino, "wb") as f_out:
        f_out.write(f_in.readline())  # cabeçalho
        for linha in f_in:
            lidas += 1
            if linha.split(b"$", 1)[0] in ids_bytes:  # primaryid é o primeiro campo
                f_out.write(linha)
                gravadas += 1
    return lidas, gravadas


def recortar(trimestre: int, ano: int, data_inicio: str, data_fim: str) -> str:
    """
    Gera o recorte das tabelas para o intervalo (AAAAMMDD, inclusivo) e devolve o nome da pasta criada.
    """
    sufixo_trimestre = f"{ano % 100:02d}Q{trimestre}"                       # ex.: 26Q3
    pasta_origem = RAIZ_PROJETO / f"faers_ascii_{ano}q{trimestre}" / "ASCII"
    pasta_saida = PASTA_SIMULACAO / f"faers_recorte_{data_inicio}_{data_fim}"
    pasta_saida.mkdir(parents=True, exist_ok=True)

    # meses do trimestre, usados só no diagnóstico
    meses_trimestre = [f"{ano}{m:02d}" for m in range((trimestre - 1) * 3 + 1, trimestre * 3 + 1)]

    # lê a DEMO e roda o diagnóstico das datas
    campos_data = CAMPOS_DATA
    demo = pd.read_csv(
        pasta_origem / f"DEMO{sufixo_trimestre}.txt",
        sep="$", dtype=str, quoting=3, encoding="latin-1",
        usecols=["primaryid"] + campos_data,
    )
    print(f"Casos no trimestre: {len(demo):,}")
    diagnosticar_datas(demo, meses_trimestre)

    # seleciona os casos do intervalo e guarda os primaryid
    demo_recorte = demo[demo[CAMPO_DATA].between(data_inicio, data_fim)]
    ids_recorte = set(demo_recorte["primaryid"])
    print(f"Casos entre {data_inicio} e {data_fim} (por {CAMPO_DATA}): {len(ids_recorte):,}")

    # quantidade de casos por dia, com o dia da semana
    casos_por_dia = demo_recorte[CAMPO_DATA].value_counts().sort_index().rename("casos").to_frame()
    casos_por_dia["dia_semana"] = pd.to_datetime(casos_por_dia.index, format="%Y%m%d").day_name()
    print(casos_por_dia)

    # grava em cada tabela só as linhas dos casos selecionados e monta o resumo
    resumo = []
    for tabela in TABELAS:
        origem = pasta_origem / f"{tabela}{sufixo_trimestre}.txt"
        destino = pasta_saida / f"{tabela}{sufixo_trimestre}_{data_inicio}_{data_fim}.txt"
        lidas, gravadas = filtrar_arquivo(origem, destino, ids_recorte)
        resumo.append({"tabela": tabela, "linhas_trimestre": lidas, "linhas_recorte": gravadas,
                       "tamanho_recorte_MB": round(destino.stat().st_size / 1024**2, 1)})

    resumo = pd.DataFrame(resumo)
    resumo.loc["total"] = ["TOTAL", resumo.linhas_trimestre.sum(), resumo.linhas_recorte.sum(),
                           resumo.tamanho_recorte_MB.sum()]
    print(resumo)

    # confere se todo primaryid das tabelas filhas existe na DEMO do recorte
    for tabela in TABELAS[1:]:
        filho = pd.read_csv(pasta_saida / f"{tabela}{sufixo_trimestre}_{data_inicio}_{data_fim}.txt",
                            sep="$", dtype=str, quoting=3, encoding="latin-1", usecols=["primaryid"])
        orfaos = set(filho["primaryid"]) - ids_recorte
        print(f"{tabela}: {len(filho):,} linhas | órfãos: {len(orfaos)}")

    return pasta_saida.name
