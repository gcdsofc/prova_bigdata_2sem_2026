"""Estagio wordcount: contagem de palavras no paradigma MapReduce (Hadoop).

As fases do MapReduce estao explicitas, como num job Hadoop:

1. **input split**  - o arquivo e dividido em blocos de linhas (como os
   blocos do HDFS que viram InputSplits);
2. **map**          - cada mapper emite pares ``(palavra, 1)``;
3. **combine**      - agregacao local por mapper (reduz o trafego do shuffle);
4. **partition**    - cada chave vai para um reducer por ``hash(chave) % R``;
5. **shuffle/sort** - cada reducer recebe suas chaves ordenadas e agrupadas;
6. **reduce**       - soma os valores de cada chave;
7. **output**       - une as saidas dos reducers e ordena pelo contrato.

Os mappers e reducers rodam em paralelo num pool de processos, que faz o papel
dos TaskTrackers/containers YARN. A particao usa um hash estavel (crc32) e nao o
``hash()`` do Python, que e aleatorizado por processo.
"""
from __future__ import annotations

import zlib
from collections import defaultdict
from concurrent.futures import ProcessPoolExecutor
from itertools import groupby
from operator import itemgetter
from typing import Iterable, Iterator

from ..common import require_file, write_csv

NUM_MAPPERS = 4
NUM_REDUCERS = 2


# ----------------------------- fases ----------------------------------------
def input_splits(lines: list[str], n: int) -> list[list[str]]:
    """Divide a entrada em ``n`` splits contiguos (sem quebrar linhas)."""
    n = max(1, min(n, len(lines) or 1))
    size = -(-len(lines) // n) if lines else 0
    return [lines[i:i + size] for i in range(0, len(lines), size)] if lines else [[]]


def mapper(line: str) -> Iterator[tuple[str, int]]:
    """map: emite (palavra, 1). Palavra = token de ``str.split()``, case preservado."""
    for word in line.split():
        yield word, 1


def combiner(pairs: Iterable[tuple[str, int]]) -> dict[str, int]:
    """combine: soma local dentro do mapper."""
    acc: dict[str, int] = defaultdict(int)
    for k, v in pairs:
        acc[k] += v
    return dict(acc)


def partitioner(key: str, num_reducers: int) -> int:
    return zlib.crc32(key.encode("utf-8")) % num_reducers


def map_task(split: list[str], num_reducers: int = NUM_REDUCERS) -> list[list[tuple[str, int]]]:
    """Tarefa de map completa: map -> combine -> particiona para os reducers."""
    combined = combiner(pair for line in split for pair in mapper(line))
    partitions: list[list[tuple[str, int]]] = [[] for _ in range(num_reducers)]
    for k, v in combined.items():
        partitions[partitioner(k, num_reducers)].append((k, v))
    return partitions


def shuffle_sort(map_outputs: list[list[list[tuple[str, int]]]], r: int) -> list[tuple[str, int]]:
    """shuffle: coleta a particao ``r`` de todos os mappers e ordena por chave."""
    received = [pair for out in map_outputs for pair in out[r]]
    received.sort(key=itemgetter(0))
    return received


def reducer(key: str, values: Iterable[int]) -> tuple[str, int]:
    """reduce: soma as contagens de uma palavra."""
    return key, sum(values)


def reduce_task(sorted_pairs: list[tuple[str, int]]) -> list[tuple[str, int]]:
    return [reducer(k, (v for _, v in grp)) for k, grp in groupby(sorted_pairs, key=itemgetter(0))]


# ----------------------------- driver ---------------------------------------
def mapreduce_wordcount(lines: list[str], num_mappers: int = NUM_MAPPERS,
                        num_reducers: int = NUM_REDUCERS, parallel: bool = True) -> list[tuple[str, int]]:
    splits = input_splits(lines, num_mappers)
    if parallel and len(splits) > 1:
        with ProcessPoolExecutor(max_workers=min(len(splits), num_mappers)) as pool:
            map_outputs = list(pool.map(map_task, splits, [num_reducers] * len(splits)))
            shuffled = [shuffle_sort(map_outputs, r) for r in range(num_reducers)]
            reduce_outputs = list(pool.map(reduce_task, shuffled))
    else:
        map_outputs = [map_task(s, num_reducers) for s in splits]
        reduce_outputs = [reduce_task(shuffle_sort(map_outputs, r)) for r in range(num_reducers)]
    result = [kv for out in reduce_outputs for kv in out]
    # Ordenacao do contrato: count desc, word asc.
    result.sort(key=lambda kv: (-kv[1], kv[0]))
    return result


def run(input_path: str, output_path: str) -> None:
    src = require_file(input_path, "titles.txt")
    with src.open("r", encoding="utf-8") as fh:
        lines = fh.read().splitlines()
    try:
        result = mapreduce_wordcount(lines)
    except (OSError, PermissionError):  # ambiente sem suporte a multiprocessing
        result = mapreduce_wordcount(lines, parallel=False)
    write_csv(output_path, ["word", "count"], result)
