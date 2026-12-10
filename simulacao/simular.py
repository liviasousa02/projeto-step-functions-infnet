"""
Separa as tabelas de um recorte em arquivos diários, um por dia de fda_dt, no formato da simulação.
"""

from collections import defaultdict
from pathlib import Path

PASTA_SIMULACAO = Path(__file__).resolve().parent

# ---------- Parâmetros ----------
SUFIXO_TRIMESTRE = "26Q3"
TABELAS = ["DEMO", "DRUG", "OUTC"]   # a DEMO precisa ser a primeira
CAMPO_DATA = "fda_dt"
SEPARADOR = b"$"


def arquivo_recorte(pasta_recorte: Path, tabela: str, sufixo_recorte: str) -> Path:
    """Caminho do arquivo de uma tabela dentro da pasta do recorte."""
    return pasta_recorte / f"{tabela}{SUFIXO_TRIMESTRE}{sufixo_recorte}.txt"


def caminho_diario(pasta_saida: Path, tabela: str, data: str) -> Path:
    """Caminho do arquivo diário no padrão tabela/year=AAAA/month=MM/day=DD. `data` é AAAAMMDD."""
    ano, mes, dia = data[:4], data[4:6], data[6:8]
    return (pasta_saida / tabela.lower() / f"year={ano}" / f"month={mes}" / f"day={dia}"
            / f"{tabela}{SUFIXO_TRIMESTRE}_{data}.txt")


def mapear_dia_por_caso(arquivo_demo: Path) -> dict[bytes, str]:
    """Lê a DEMO do recorte e devolve o dia (fda_dt) de cada primaryid. Para se algum dia for inválido."""
    with open(arquivo_demo, "rb") as f:
        cabecalho = f.readline().rstrip(b"\r\n").split(SEPARADOR)
        idx_data = cabecalho.index(CAMPO_DATA.encode())  # posição da coluna fda_dt
        dia_por_caso = {}
        for linha in f:
            campos = linha.split(SEPARADOR)
            data = campos[idx_data].decode("ascii")
            if len(data) != 8 or not data.isdigit():
                raise ValueError(f"{CAMPO_DATA} inválido no caso {campos[0]!r}: {data!r}")
            dia_por_caso[campos[0]] = data
    return dia_por_caso


def separar_tabela(tabela: str, dia_por_caso: dict[bytes, str], pasta_recorte: Path,
                   sufixo_recorte: str, pasta_saida: Path) -> dict[str, int]:
    """Agrupa as linhas da tabela por dia do caso e grava um arquivo por dia. Devolve {data: linhas}."""
    linhas_por_dia: dict[str, list[bytes]] = defaultdict(list)
    with open(arquivo_recorte(pasta_recorte, tabela, sufixo_recorte), "rb") as f:
        cabecalho = f.readline()
        for linha in f:
            primaryid = linha.split(SEPARADOR, 1)[0]
            if primaryid not in dia_por_caso:  # linha sem caso na DEMO: interrompe
                raise ValueError(f"{tabela}: primaryid {primaryid!r} não existe na DEMO do recorte")
            linhas_por_dia[dia_por_caso[primaryid]].append(linha)

    # grava cada dia com o cabeçalho original, sem alterar as linhas
    for data, linhas in linhas_por_dia.items():
        destino = caminho_diario(pasta_saida, tabela, data)
        destino.parent.mkdir(parents=True, exist_ok=True)
        with open(destino, "wb") as f_out:
            f_out.write(cabecalho)
            f_out.writelines(linhas)
    return {data: len(linhas) for data, linhas in linhas_por_dia.items()}


def simular(nome_pasta_recorte: str) -> None:
    """Gera os arquivos diários a partir da pasta do recorte e imprime um resumo com a conferência."""
    pasta_recorte = PASTA_SIMULACAO / nome_pasta_recorte
    sufixo_recorte = nome_pasta_recorte.removeprefix("faers_recorte")   # ex.: _20260901_20260914
    pasta_saida = PASTA_SIMULACAO / "faers_simulacao"

    dia_por_caso = mapear_dia_por_caso(arquivo_recorte(pasta_recorte, "DEMO", sufixo_recorte))
    dias = sorted(set(dia_por_caso.values()))

    resumo = {tabela: separar_tabela(tabela, dia_por_caso, pasta_recorte, sufixo_recorte, pasta_saida)
              for tabela in TABELAS}

    # tabela de linhas gravadas por dia e tabela
    print(f"{'dia':<10}" + "".join(f"{t:>10}" for t in TABELAS))
    for data in dias:
        print(f"{data:<10}" + "".join(f"{resumo[t].get(data, 0):>10,}" for t in TABELAS))
    print(f"{'TOTAL':<10}" + "".join(f"{sum(resumo[t].values()):>10,}" for t in TABELAS))

    # confere se o total gravado bate com as linhas do recorte, sem contar o cabeçalho
    for tabela in TABELAS:
        with open(arquivo_recorte(pasta_recorte, tabela, sufixo_recorte), "rb") as f:
            total_recorte = sum(1 for _ in f) - 1
        total_gravado = sum(resumo[tabela].values())
        status = "OK" if total_recorte == total_gravado else "DIVERGENTE"
        print(f"{tabela}: recorte {total_recorte:,} | gravado {total_gravado:,} -> {status}")

    n_arquivos = sum(len(r) for r in resumo.values())
    print(f"\n{n_arquivos} arquivos gerados em {pasta_saida.resolve()}")
