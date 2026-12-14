package ufes.soe.bgp;

import java.util.List;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PrefixoIpTest {

    @Test
    void supernets_ipv4_sobem_do_subprefixo_ate_o_bloco_da_rib() {
        List<String> cadeia = PrefixoIp.supernets("208.65.153.128/25");
        assertEquals("208.65.153.128/25", cadeia.get(0));
        assertEquals("208.65.153.0/24", cadeia.get(1));
        assertEquals("208.65.152.0/23", cadeia.get(2));
        assertEquals("208.65.152.0/22", cadeia.get(3));
        assertEquals("0.0.0.0/0", cadeia.get(cadeia.size() - 1));
    }

    @Test
    void supernets_ipv6_comprimem_no_formato_rfc5952_compativel_com_python() {
        List<String> cadeia = PrefixoIp.supernets("2800:540:2000::/44");
        assertEquals("2800:540:2000::/44", cadeia.get(0));
        assertTrue(cadeia.contains("2800::/12"),
                "esperado 2800::/12 na cadeia IPv6, veio: " + cadeia.subList(0, Math.min(35, cadeia.size())));
        assertEquals("::/0", cadeia.get(cadeia.size() - 1));
    }

    @Test
    void compara_especificidade_de_prefixos() {
        assertTrue(PrefixoIp.ehMaisEspecifico("208.65.153.0/25", "208.65.153.0/24"));
        assertTrue(PrefixoIp.ehMaisEspecifico("208.65.153.0/24", "208.65.152.0/22"));
        assertFalse(PrefixoIp.ehMaisEspecifico("208.65.153.0/24", "208.65.153.0/24"));
    }
}
