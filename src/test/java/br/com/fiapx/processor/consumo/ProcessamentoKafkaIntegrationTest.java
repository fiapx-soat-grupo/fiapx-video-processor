package br.com.fiapx.processor.consumo;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.when;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

import br.com.fiapx.processor.armazenamento.ArmazenamentoArquivos;
import br.com.fiapx.processor.armazenamento.ArmazenamentoException;
import br.com.fiapx.processor.evento.EventoVideo;
import br.com.fiapx.processor.evento.TestEventos;
import br.com.fiapx.processor.evento.TiposEvento;
import br.com.fiapx.processor.processamento.CompactadorZip;
import br.com.fiapx.processor.processamento.ExtratorDeFrames;
import br.com.fiapx.processor.processamento.VideoInvalidoException;
import tools.jackson.databind.json.JsonMapper;

/**
 * Fluxo completo com um Kafka de verdade (embutido no teste, sem Docker): mensagem no topico
 * solicitado → listener → topicos de retry → -dlt → evento no topico de eventos.
 * <p>
 * S3, ffmpeg e zip sao simulados: aqui o que se testa e o caminho das mensagens. Esperas de retry
 * reduzidas para 200 ms.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE, properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "fiapx.topicos.particoes=1",
        "fiapx.retry.tentativas=3",
        "fiapx.retry.intervalo-inicial-ms=200",
        "fiapx.retry.intervalo-maximo-ms=1000"
})
@EmbeddedKafka(partitions = 1)
class ProcessamentoKafkaIntegrationTest {

    private static final String TOPICO_SOLICITADO = "video.processamento.solicitado";
    private static final String TOPICO_EVENTOS = "video.processamento.eventos";
    private static final Duration LIMITE = Duration.ofSeconds(60);

    @Autowired
    private EmbeddedKafkaBroker broker;
    @Autowired
    private KafkaTemplate<String, String> kafka;
    @Autowired
    private JsonMapper json;

    @MockitoBean
    private ArmazenamentoArquivos armazenamento;
    @MockitoBean
    private ExtratorDeFrames extrator;
    @MockitoBean
    private CompactadorZip compactador;

    private KafkaConsumer<String, String> consumidorEventos;

    @BeforeEach
    void configurar() {
        when(extrator.extrair(any(), any())).thenReturn(List.of(Path.of("frame_0001.png"), Path.of("frame_0002.png")));
        when(compactador.compactar(any(), any())).thenAnswer(chamada -> chamada.getArgument(1));

        Map<String, Object> configuracao = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString(),
                ConsumerConfig.GROUP_ID_CONFIG, "teste-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumidorEventos = new KafkaConsumer<>(configuracao);
        consumidorEventos.subscribe(List.of(TOPICO_EVENTOS));
    }

    @AfterEach
    void fechar() {
        consumidorEventos.close();
    }

    @Test
    void videoProcessadoPublicaIniciadoEDepoisProcessado() {
        UUID videoId = UUID.randomUUID();

        enviar(TestEventos.solicitado(videoId));

        List<EventoVideo> eventos = esperarAte(videoId, TiposEvento.PROCESSADO);
        assertThat(eventos).extracting(EventoVideo::tipo).containsExactly(TiposEvento.INICIADO, TiposEvento.PROCESSADO);
        assertThat(eventos.getLast().quantidadeFrames()).isEqualTo(2);
    }

    @Test
    void videoCorrompidoVaiDiretoParaODltSemRetry() {
        UUID videoId = UUID.randomUUID();
        when(extrator.extrair(argThat(caminho -> caminho != null && caminho.toString().contains(videoId.toString())), any()))
                .thenThrow(new VideoInvalidoException("Erro no ffmpeg (codigo 1)"));

        enviar(TestEventos.solicitado(videoId));

        List<EventoVideo> eventos = esperarAte(videoId, TiposEvento.FALHOU);
        // Uma unica tentativa: falha definitiva nao passa pelos topicos de retry.
        assertThat(eventos).extracting(EventoVideo::tipo).containsExactly(TiposEvento.INICIADO, TiposEvento.FALHOU);
        assertThat(eventos.getLast().motivo()).isEqualTo("DEFINITIVO");
        assertThat(eventos.getLast().erro()).contains("Erro no ffmpeg");
    }

    @Test
    void falhaTemporariaERetentadaEDepoisProcessa() {
        UUID videoId = UUID.randomUUID();
        EventoVideo solicitado = TestEventos.solicitado(videoId);
        doThrow(new ArmazenamentoException("S3 fora do ar", null))
                .doNothing()
                .when(armazenamento).baixar(eq(solicitado.objetoVideo()), any());

        enviar(solicitado);

        List<EventoVideo> eventos = esperarAte(videoId, TiposEvento.PROCESSADO);
        // Duas tentativas: a primeira falhou no S3, a segunda (no topico de retry) deu certo.
        assertThat(eventos).extracting(EventoVideo::tipo)
                .containsExactly(TiposEvento.INICIADO, TiposEvento.INICIADO, TiposEvento.PROCESSADO);
    }

    @Test
    void falhaTemporariaQuePersisteTerminaEmTentativasEsgotadas() {
        UUID videoId = UUID.randomUUID();
        EventoVideo solicitado = TestEventos.solicitado(videoId);
        doThrow(new ArmazenamentoException("S3 fora do ar", null))
                .when(armazenamento).baixar(eq(solicitado.objetoVideo()), any());

        enviar(solicitado);

        List<EventoVideo> eventos = esperarAte(videoId, TiposEvento.FALHOU);
        // fiapx.retry.tentativas=3: tres INICIADO e depois a falha.
        assertThat(eventos).extracting(EventoVideo::tipo).containsExactly(
                TiposEvento.INICIADO, TiposEvento.INICIADO, TiposEvento.INICIADO, TiposEvento.FALHOU);
        assertThat(eventos.getLast().motivo()).isEqualTo("TENTATIVAS_ESGOTADAS");
    }

    @Test
    void videoJaProcessadoNaoEProcessadoDeNovo() {
        UUID videoId = UUID.randomUUID();
        when(armazenamento.existe("videos/" + videoId + "/frames.zip")).thenReturn(true);
        doNothing().when(armazenamento).enviar(any(), anyString(), anyString());

        enviar(TestEventos.solicitado(videoId));

        assertThat(esperarAte(videoId, TiposEvento.PROCESSADO)).extracting(EventoVideo::tipo)
                .containsExactly(TiposEvento.PROCESSADO);
    }

    private void enviar(EventoVideo evento) {
        kafka.send(TOPICO_SOLICITADO, evento.videoId().toString(), json.writeValueAsString(evento));
    }

    /** Le o topico de eventos ate chegar o evento final do video (ou estourar o limite). */
    private List<EventoVideo> esperarAte(UUID videoId, String tipoFinal) {
        List<EventoVideo> doVideo = new ArrayList<>();
        long fim = System.nanoTime() + LIMITE.toNanos();
        while (System.nanoTime() < fim) {
            for (ConsumerRecord<String, String> registro : consumidorEventos.poll(Duration.ofMillis(500))) {
                EventoVideo evento = json.readValue(registro.value(), EventoVideo.class);
                if (videoId.equals(evento.videoId())) {
                    doVideo.add(evento);
                    if (tipoFinal.equals(evento.tipo())) {
                        return doVideo;
                    }
                }
            }
        }
        throw new AssertionError("Evento " + tipoFinal + " do video " + videoId + " nao chegou. Recebidos: " + doVideo);
    }
}
