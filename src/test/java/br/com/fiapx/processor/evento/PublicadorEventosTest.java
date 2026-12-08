package br.com.fiapx.processor.evento;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import br.com.fiapx.processor.config.ProcessorProperties;
import tools.jackson.databind.json.JsonMapper;

class PublicadorEventosTest {

    private KafkaTemplate<String, String> kafka;
    private PublicadorEventos publicador;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void configurar() {
        kafka = mock(KafkaTemplate.class);
        ProcessorProperties propriedades = new ProcessorProperties(
                new ProcessorProperties.Topicos("solicitado", "eventos", 1), null, null, null);
        publicador = new PublicadorEventos(kafka, JsonMapper.builder().build(), propriedades);
    }

    @Test
    void publicaComAChaveDoVideoEEsperaAConfirmacao() {
        UUID videoId = UUID.randomUUID();
        when(kafka.send(anyString(), anyString(), anyString()))
                .thenReturn(CompletableFuture.completedFuture((SendResult<String, String>) null));

        publicador.publicar(TestEventos.solicitado(videoId).iniciado("pod-1"));

        ArgumentCaptor<String> payload = ArgumentCaptor.forClass(String.class);
        verify(kafka).send(eq("eventos"), eq(videoId.toString()), payload.capture());
        assertThat(payload.getValue()).contains("VideoProcessamentoIniciado");
    }

    @Test
    void falhaDoBrokerViraPublicacaoException() {
        when(kafka.send(anyString(), anyString(), anyString()))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("broker fora")));
        EventoVideo evento = TestEventos.solicitado(UUID.randomUUID()).iniciado("pod-1");

        assertThatThrownBy(() -> publicador.publicar(evento))
                .isInstanceOf(PublicacaoException.class)
                .hasMessageContaining("VideoProcessamentoIniciado");
    }
}
