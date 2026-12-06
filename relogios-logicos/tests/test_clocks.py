"""Testes unitários das regras formais dos relógios e do validador."""
import os, sys, unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "process"))
sys.path.insert(0, os.path.join(ROOT, "monitor"))

from clocks import LamportClock, VectorClock, compare_vectors  # noqa: E402
from verify import verify  # noqa: E402


class LamportTests(unittest.TestCase):
    def test_tick_incrementa(self):
        c = LamportClock()
        self.assertEqual([c.tick(), c.tick(), c.tick()], [1, 2, 3])

    def test_receive_usa_max_mais_um(self):
        c = LamportClock(); c.value = 5
        self.assertEqual(c.receive(3), 6)    # max(5,3)+1
        self.assertEqual(c.receive(20), 21)  # max(6,20)+1


class VectorTests(unittest.TestCase):
    def test_tick_so_incrementa_propria_posicao(self):
        v = VectorClock(3, 1)
        self.assertEqual(v.tick(), [0, 1, 0])
        self.assertEqual(v.tick(), [0, 2, 0])

    def test_receive_faz_max_e_incrementa_propria_posicao(self):
        v = VectorClock(3, 0); v.v = [2, 1, 0]
        self.assertEqual(v.receive([1, 4, 3]), [3, 4, 3])  # max=[2,4,3], depois V[0]+=1

    def test_receive_tamanho_invalido(self):
        with self.assertRaises(ValueError):
            VectorClock(3, 0).receive([1, 2])

    def test_comparacao(self):
        self.assertEqual(compare_vectors([1, 0, 0], [2, 1, 0]), "before")
        self.assertEqual(compare_vectors([2, 1, 0], [1, 0, 0]), "after")
        self.assertEqual(compare_vectors([1, 0, 0], [0, 1, 0]), "concurrent")
        self.assertEqual(compare_vectors([1, 1, 0], [1, 1, 0]), "equal")


def ev(proc, idx, seq, typ, lb, la, vb, va, msg_id=None, ml=None, mv=None):
    return {"event_id": f"{proc}#{seq}", "process": proc, "index": idx, "seq": seq, "type": typ, "msg_id": msg_id,
            "lamport_before": lb, "lamport_after": la, "vector_before": vb, "vector_after": va,
            "msg_lamport": ml, "msg_vector": mv, "ts": float(seq * 10 + idx)}


class VerifyTests(unittest.TestCase):
    def cenario(self):
        return [
            ev("P1", 0, 1, "ENVIO", 0, 1, [0, 0], [1, 0], "P1-m1", 1, [1, 0]),
            ev("P2", 1, 1, "INTERNO", 0, 1, [0, 0], [0, 1]),                      # concorrente com o envio
            ev("P2", 1, 2, "RECEBIMENTO", 1, 2, [0, 1], [1, 2], "P1-m1", 1, [1, 0]),
        ]

    def test_cenario_correto(self):
        r = verify(self.cenario())
        self.assertTrue(r["ok"], r["violations"])
        self.assertEqual(r["messages_checked"], 1)
        self.assertEqual(r["concurrent_pairs"], 1)   # envio P1#1 ∥ interno P2#1

    def test_detecta_regra_violada(self):
        evs = self.cenario()
        evs[2]["lamport_after"] = 5
        self.assertFalse(verify(evs)["ok"])

    def test_detecta_vetor_errado_no_recebimento(self):
        evs = self.cenario()
        evs[2]["vector_after"] = [0, 2]   # esqueceu o max com o vetor da mensagem
        self.assertFalse(verify(evs)["ok"])


if __name__ == "__main__":
    unittest.main()
