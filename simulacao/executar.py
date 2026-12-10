"""
Roda o recorte do trimestre e depois gera os arquivos diários da simulação.
"""

from recortar import recortar
from simular import simular

TRIMESTRE = 3
ANO = 2026
DATA_INICIO = "20260901"   # início do recorte (AAAAMMDD, inclusive)
DATA_FIM = "20260914"      # fim do recorte (AAAAMMDD, inclusive)


def main() -> None:
    """Recorta o período e gera a simulação a partir da pasta criada."""
    pasta_recorte = recortar(TRIMESTRE, ANO, DATA_INICIO, DATA_FIM)
    simular(pasta_recorte)


if __name__ == "__main__":
    main()
