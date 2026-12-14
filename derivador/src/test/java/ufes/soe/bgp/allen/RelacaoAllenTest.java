package ufes.soe.bgp.allen;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RelacaoAllenTest {

    @Test
    void intervalo_rejeita_fim_anterior_ao_inicio() {
        assertThrows(IllegalArgumentException.class, () -> new Intervalo(200, 100));
    }

    @Test
    void todas_as_treze_relacoes_de_allen_e_suas_inversas() {
        // 1. BEFORE / AFTER
        verificarPar(new Intervalo(10, 20), new Intervalo(30, 40),
                RelacaoAllen.BEFORE, RelacaoAllen.AFTER, false);
        // 2. MEETS / MET_BY
        verificarPar(new Intervalo(10, 20), new Intervalo(20, 40),
                RelacaoAllen.MEETS, RelacaoAllen.MET_BY, false);
        // 3. OVERLAPS / OVERLAPPED_BY
        verificarPar(new Intervalo(10, 30), new Intervalo(20, 40),
                RelacaoAllen.OVERLAPS, RelacaoAllen.OVERLAPPED_BY, true);
        // 4. STARTS / STARTED_BY
        verificarPar(new Intervalo(10, 20), new Intervalo(10, 40),
                RelacaoAllen.STARTS, RelacaoAllen.STARTED_BY, true);
        // 5. DURING / CONTAINS
        verificarPar(new Intervalo(15, 25), new Intervalo(10, 40),
                RelacaoAllen.DURING, RelacaoAllen.CONTAINS, true);
        // 6. FINISHES / FINISHED_BY
        verificarPar(new Intervalo(25, 40), new Intervalo(10, 40),
                RelacaoAllen.FINISHES, RelacaoAllen.FINISHED_BY, true);
        // 7. EQUALS
        verificarPar(new Intervalo(10, 40), new Intervalo(10, 40),
                RelacaoAllen.EQUALS, RelacaoAllen.EQUALS, true);
    }

    @Test
    void intervalos_pontuais_mantem_simetria_das_inversas() {
        // Hunting [10, 20] seguido de retirada pontual [20, 20] -> MEETS
        verificarPar(new Intervalo(10, 20), Intervalo.pontual(20),
                RelacaoAllen.MEETS, RelacaoAllen.MET_BY, false);
        // Defesa pontual [15, 15] durante sequestro [10, 20] -> DURING / CONTAINS
        verificarPar(Intervalo.pontual(15), new Intervalo(10, 20),
                RelacaoAllen.DURING, RelacaoAllen.CONTAINS, true);
        // Inicio simultaneo [10, 10] e [10, 20] -> STARTS / STARTED_BY
        verificarPar(Intervalo.pontual(10), new Intervalo(10, 20),
                RelacaoAllen.STARTS, RelacaoAllen.STARTED_BY, true);
    }

    @Test
    void tolerancia_classifica_lacuna_curta_como_meets_e_lacuna_longa_como_before() {
        Intervalo hunting = new Intervalo(1000, 5000);
        Intervalo retiradaProxima = Intervalo.pontual(15000);   // 10s depois
        Intervalo retiradaDistante = Intervalo.pontual(60000);  // 55s depois

        assertEquals(RelacaoAllen.MEETS,
                RelacaoAllen.entreComTolerancia(hunting, retiradaProxima, 30_000L));
        assertEquals(RelacaoAllen.MET_BY,
                RelacaoAllen.entreComTolerancia(retiradaProxima, hunting, 30_000L));
        assertEquals(RelacaoAllen.BEFORE,
                RelacaoAllen.entreComTolerancia(hunting, retiradaDistante, 30_000L));
    }

    @Test
    void caso_youtube_2008_sequestro_e_defesa_evoluem_de_contains_para_overlaps() {
        // 18:47:54 -> 20:18:43 (sequestro ainda ativo) vs defesa iniciada as 20:07:25
        Intervalo sequestroAtivo = new Intervalo(1203878874_000L, 1203884323_000L);
        Intervalo defesaEmCurso = new Intervalo(1203883645_000L, 1203884323_000L);
        assertEquals(RelacaoAllen.FINISHED_BY, RelacaoAllen.entre(sequestroAtivo, defesaEmCurso));
        assertTrue(RelacaoAllen.entre(sequestroAtivo, defesaEmCurso).haIntersecaoTemporal());

        // Apos retirada do sequestrador as 21:01:00 enquanto defesa segue ate 21:10:00 -> OVERLAPS
        Intervalo sequestroEncerrado = new Intervalo(1203878874_000L, 1203886860_000L);
        Intervalo defesaPersistente = new Intervalo(1203883645_000L, 1203887400_000L);
        assertEquals(RelacaoAllen.OVERLAPS, RelacaoAllen.entre(sequestroEncerrado, defesaPersistente));
    }

    private static void verificarPar(Intervalo a, Intervalo b, RelacaoAllen esperada,
                                     RelacaoAllen inversaEsperada, boolean intersecao) {
        RelacaoAllen r = RelacaoAllen.entre(a, b);
        RelacaoAllen rInv = RelacaoAllen.entre(b, a);
        assertEquals(esperada, r);
        assertEquals(inversaEsperada, rInv);
        assertEquals(inversaEsperada, r.inversa());
        assertEquals(esperada, rInv.inversa());
        if (intersecao) {
            assertTrue(r.haIntersecaoTemporal());
            assertTrue(rInv.haIntersecaoTemporal());
        } else {
            assertFalse(r.haIntersecaoTemporal());
            assertFalse(rInv.haIntersecaoTemporal());
        }
    }
}
