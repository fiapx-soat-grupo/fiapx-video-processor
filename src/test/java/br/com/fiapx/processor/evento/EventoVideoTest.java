package br.com.fiapx.processor.evento;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.UUID;

import org.junit.jupiter.api.Test;

import tools.jackson.databind.json.JsonMapper;

class EventoVideoTest {

    private final JsonMapper json = JsonMapper.builder().build();

    @Test
    void serializaSoOsCamposPreenchidosELeDeVolta() {
        EventoVideo solicitado = TestEventos.solicitado(UUID.randomUUID());

        String texto = json.writeValueAsString(solicitado);
        EventoVideo lido = json.readValue(texto, EventoVideo.class);

        assertThat(texto).contains("\"tipo\":\"VideoProcessamentoSolicitado\"").doesNotContain("objetoZip");
        assertThat(lido).isEqualTo(solicitado);
    }

    @Test
    void ignoraCamposDesconhecidos() {
        String texto = "{\"eventId\":\"1\",\"tipo\":\"VideoProcessamentoSolicitado\",\"versao\":1,"
                + "\"campoNovo\":\"x\",\"videoId\":\"" + UUID.randomUUID() + "\"}";

        assertThat(json.readValue(texto, EventoVideo.class).tipo()).isEqualTo(TiposEvento.SOLICITADO);
    }

    @Test
    void eventosDerivadosTemNovoIdEMantemOVideoEOUsuario() {
        EventoVideo solicitado = TestEventos.solicitado(UUID.randomUUID());

        EventoVideo iniciado = solicitado.iniciado("pod-1");
        EventoVideo processado = solicitado.processado("videos/x/frames.zip", 10, 1500L, "pod-1");
        EventoVideo falhou = solicitado.falhou("corrompido", MotivoFalha.DEFINITIVO, "pod-1");

        assertThat(iniciado.tipo()).isEqualTo(TiposEvento.INICIADO);
        assertThat(iniciado.instancia()).isEqualTo("pod-1");
        assertThat(processado.tipo()).isEqualTo(TiposEvento.PROCESSADO);
        assertThat(processado.objetoZip()).isEqualTo("videos/x/frames.zip");
        assertThat(processado.quantidadeFrames()).isEqualTo(10);
        assertThat(falhou.tipo()).isEqualTo(TiposEvento.FALHOU);
        assertThat(falhou.motivo()).isEqualTo("DEFINITIVO");
        assertThat(falhou.erro()).isEqualTo("corrompido");
        assertThat(java.util.List.of(iniciado, processado, falhou)).allSatisfy(evento -> {
            assertThat(evento.eventId()).isNotEqualTo(solicitado.eventId());
            assertThat(evento.videoId()).isEqualTo(solicitado.videoId());
            assertThat(evento.emailUsuario()).isEqualTo(solicitado.emailUsuario());
            assertThat(evento.versao()).isEqualTo(EventoVideo.VERSAO_ATUAL);
            assertThat(evento.ocorridoEm()).isAfterOrEqualTo(solicitado.ocorridoEm());
        });
    }

    @Test
    void instanteEmFormatoIso() {
        EventoVideo evento = new EventoVideo("1", TiposEvento.SOLICITADO, 1, Instant.parse("2026-12-08T10:15:30Z"),
                UUID.randomUUID(), null, null, null, null, null, null, null, null, null, null);

        assertThat(json.writeValueAsString(evento)).contains("\"ocorridoEm\":\"2026-12-08T10:15:30Z\"");
    }
}
