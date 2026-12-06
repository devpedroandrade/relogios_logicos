"""Relógios lógicos: Lamport (escalar) e Vetorial.

Os dois relógios são independentes da hora física. As regras seguem
exatamente o enunciado:

Lamport
    evento local / envio : L = L + 1
    recebimento          : L = max(L, Lm) + 1

Vetorial (processo de índice i)
    evento local / envio : V[i] = V[i] + 1
    recebimento          : V[k] = max(V[k], Vm[k]) para todo k; depois V[i] = V[i] + 1

As classes NÃO são thread-safe: quem as usa (node.py) protege o conjunto
com um único lock, para que a atualização dos dois relógios e o registro do
evento sejam atômicos.
"""

from typing import List, Sequence


class LamportClock:
    def __init__(self) -> None:
        self.value = 0

    def tick(self) -> int:
        """Evento interno ou envio: L = L + 1."""
        self.value += 1
        return self.value

    def receive(self, lm: int) -> int:
        """Recebimento: L = max(L, Lm) + 1."""
        self.value = max(self.value, lm) + 1
        return self.value


class VectorClock:
    def __init__(self, n: int, i: int) -> None:
        if not 0 <= i < n:
            raise ValueError("índice do processo fora do intervalo")
        self.n = n
        self.i = i
        self.v: List[int] = [0] * n

    def tick(self) -> List[int]:
        """Evento interno ou envio: V[i] = V[i] + 1."""
        self.v[self.i] += 1
        return self.snapshot()

    def receive(self, vm: Sequence[int]) -> List[int]:
        """Recebimento: V[k] = max(V[k], Vm[k]) para todo k; depois V[i] += 1."""
        if len(vm) != self.n:
            raise ValueError(f"vetor recebido tem tamanho {len(vm)}, esperado {self.n}")
        self.v = [max(a, b) for a, b in zip(self.v, vm)]
        self.v[self.i] += 1
        return self.snapshot()

    def snapshot(self) -> List[int]:
        return list(self.v)


def compare_vectors(a: Sequence[int], b: Sequence[int]) -> str:
    """Relação causal entre dois carimbos vetoriais.

    Retorna:
      "before"     a → b  (a aconteceu antes de b)
      "after"      b → a
      "equal"      carimbos idênticos
      "concurrent" a ∥ b  (nenhum causou o outro)
    """
    le = all(x <= y for x, y in zip(a, b))
    ge = all(x >= y for x, y in zip(a, b))
    if le and ge:
        return "equal"
    if le:
        return "before"
    if ge:
        return "after"
    return "concurrent"
