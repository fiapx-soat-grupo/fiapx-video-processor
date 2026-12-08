package br.com.fiapx.processor.consumo;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import br.com.fiapx.processor.armazenamento.ArmazenamentoException;
import br.com.fiapx.processor.evento.EventoVideo;
import br.com.fiapx.processor.evento.PublicadorEventos;
import br.com.fiapx.processor.evento.TestEventos;
import br.com.fiapx.processor.evento.TiposEvento;
import br.com.fiapx.processor.processamento.ProcessadorDeVideo;
import br.com.fiapx.processor.processamento.VideoInvalidoException;
import tools.jackson.databind.json.JsonMapper;

class ProcessamentoListenerTest {

    private final JsonMapper json = JsonMapper.builder().build();
    private ProcessadorDeVideo processador;
    private PublicadorEventos publicador;
    private ProcessamentoListener listener;

    @BeforeEach
    void configurar() {
        processador = mock(ProcessadorDeVideo.class);
        publicador = mock(PublicadorEventos.class);
        listener = new ProcessamentoListener(processador, publicador, json);
    }

    @Test
    void repassaOSolicitadoParaOProcessador() {
        EventoVideo solicitado = TestEventos.solicitado(UUID.randomUUID());

        listener.processar(mensagem(json.writeValueAsString(solicitado)));

        verify(processador).processar(solicitado);
    }

    @Test
    void mensagemQueNaoEJsonEInvalida() {
        ConsumerRecord<String, String> mensagem = mensagem("nao e json");

        assertThatThrownBy(() -> listener.processar(mensagem)).isInstanceOf(EventoInvalidoException.class);
        verify(processador, never()).processar(any());
    }

    @Test
    void mensagemVaziaOuDeOutroTipoEInvalida() {
        String outroTipo = json.writeValueAsString(TestEventos.solicitado(UUID.randomUUID()).iniciado("pod"));
        ConsumerRecord<String, String> vazia = mensagem(" ");
        ConsumerRecord<String, String> tipoErrado = mensagem(outroTipo);

        assertThatThrownBy(() -> listener.processar(vazia)).isInstanceOf(EventoInvalidoException.class);
        assertThatThrownBy(() -> listener.processar(tipoErrado)).isInstanceOf(EventoInvalidoException.class);
    }

    @Test
    void dltComFalhaDefinitivaPublicaFalhouDefinitivo() {
        EventoVideo solicitado = TestEventos.solicitado(UUID.randomUUID());
        ConsumerRecord<String, String> mensagem = mensagem(json.writeValueAsString(solicitado));
        mensagem.headers().add(ProcessamentoListener.CABECALHO_EXCECAO,
                "org.springframework.kafka.listener.ListenerExecutionFailedException".getBytes(StandardCharsets.UTF_8));
        mensagem.headers().add(ProcessamentoListener.CABECALHO_CAUSA,
                VideoInvalidoException.class.getName().getBytes(StandardCharsets.UTF_8));
        mensagem.headers().add(ProcessamentoListener.CABECALHO_MENSAGEM, "corrompido".getBytes(StandardCharsets.UTF_8));

        listener.tratarDlt(mensagem);

        EventoVideo falhou = publicado();
        assertThat(falhou.tipo()).isEqualTo(TiposEvento.FALHOU);
        assertThat(falhou.motivo()).isEqualTo("DEFINITIVO");
        assertThat(falhou.erro()).isEqualTo("corrompido");
        assertThat(falhou.videoId()).isEqualTo(solicitado.videoId());
    }

    @Test
    void dltComFalhaTemporariaPublicaTentativasEsgotadas() {
        ConsumerRecord<String, String> mensagem = mensagem(json.writeValueAsString(TestEventos.solicitado(UUID.randomUUID())));
        mensagem.headers().add(ProcessamentoListener.CABECALHO_EXCECAO,
                ArmazenamentoException.class.getName().getBytes(StandardCharsets.UTF_8));
        mensagem.headers().add(ProcessamentoListener.CABECALHO_CAUSA, "classe.que.nao.Existe".getBytes(StandardCharsets.UTF_8));

        listener.tratarDlt(mensagem);

        EventoVideo falhou = publicado();
        assertThat(falhou.motivo()).isEqualTo("TENTATIVAS_ESGOTADAS");
        assertThat(falhou.erro()).isEqualTo("Falha no processamento");
    }

    @Test
    void dltLimitaOTamanhoDoErro() {
        ConsumerRecord<String, String> mensagem = mensagem(json.writeValueAsString(TestEventos.solicitado(UUID.randomUUID())));
        mensagem.headers().add(ProcessamentoListener.CABECALHO_MENSAGEM, "x".repeat(800).getBytes(StandardCharsets.UTF_8));

        listener.tratarDlt(mensagem);

        assertThat(publicado().erro()).hasSize(500);
    }

    @Test
    void dltComMensagemInvalidaSoRegistra() {
        listener.tratarDlt(mensagem("lixo"));

        verify(publicador, never()).publicar(any());
    }

    private EventoVideo publicado() {
        ArgumentCaptor<EventoVideo> evento = ArgumentCaptor.forClass(EventoVideo.class);
        verify(publicador).publicar(evento.capture());
        return evento.getValue();
    }

    private static ConsumerRecord<String, String> mensagem(String valor) {
        return new ConsumerRecord<>("video.processamento.solicitado", 0, 0L, "chave", valor);
    }
}
