package br.com.fiapx.processor.processamento;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;
import java.util.stream.Stream;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;

import br.com.fiapx.processor.armazenamento.ArmazenamentoArquivos;
import br.com.fiapx.processor.armazenamento.ArmazenamentoException;
import br.com.fiapx.processor.config.ProcessorProperties;
import br.com.fiapx.processor.evento.EventoVideo;
import br.com.fiapx.processor.evento.PublicadorEventos;
import br.com.fiapx.processor.evento.TestEventos;
import br.com.fiapx.processor.evento.TiposEvento;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

class ProcessadorDeVideoTest {

    @TempDir
    Path pastaTrabalho;

    private ArmazenamentoArquivos armazenamento;
    private ExtratorDeFrames extrator;
    private CompactadorZip compactador;
    private PublicadorEventos publicador;
    private SimpleMeterRegistry metricas;
    private ProcessadorDeVideo processador;

    @BeforeEach
    void configurar() {
        armazenamento = mock(ArmazenamentoArquivos.class);
        extrator = mock(ExtratorDeFrames.class);
        compactador = mock(CompactadorZip.class);
        publicador = mock(PublicadorEventos.class);
        metricas = new SimpleMeterRegistry();
        ProcessorProperties propriedades = new ProcessorProperties(null, null,
                new ProcessorProperties.Processamento("ffmpeg", 1, pastaTrabalho), null);
        processador = new ProcessadorDeVideo(armazenamento, extrator, compactador, publicador, metricas, propriedades);
    }

    @Test
    void processaPublicaIniciadoEProcessadoEApagaAPastaDeTrabalho() {
        UUID videoId = UUID.randomUUID();
        EventoVideo solicitado = TestEventos.solicitado(videoId);
        when(extrator.extrair(any(), any())).thenReturn(List.of(Path.of("frame_0001.png"), Path.of("frame_0002.png")));
        when(compactador.compactar(any(), any())).thenAnswer(chamada -> chamada.getArgument(1));

        processador.processar(solicitado);

        InOrder ordem = inOrder(publicador, armazenamento, extrator, compactador);
        ArgumentCaptor<EventoVideo> eventos = ArgumentCaptor.forClass(EventoVideo.class);
        ordem.verify(publicador).publicar(eventos.capture());
        ordem.verify(armazenamento).baixar(eq(solicitado.objetoVideo()), any());
        ordem.verify(extrator).extrair(any(), any());
        ordem.verify(compactador).compactar(any(), any());
        ordem.verify(armazenamento).enviar(any(), eq("videos/" + videoId + "/frames.zip"), eq("application/zip"));
        ordem.verify(publicador).publicar(eventos.capture());

        assertThat(eventos.getAllValues()).extracting(EventoVideo::tipo)
                .containsExactly(TiposEvento.INICIADO, TiposEvento.PROCESSADO);
        EventoVideo processado = eventos.getAllValues().get(1);
        assertThat(processado.quantidadeFrames()).isEqualTo(2);
        assertThat(processado.objetoZip()).isEqualTo("videos/" + videoId + "/frames.zip");
        assertThat(processado.duracaoMs()).isNotNull();
        assertThat(pastaVazia()).isTrue();
        assertThat(metricas.get(ProcessadorDeVideo.METRICA_TEMPO).tag("resultado", "sucesso").timer().count()).isEqualTo(1);
    }

    @Test
    void videoJaProcessadoSoRepublicaAConclusao() {
        UUID videoId = UUID.randomUUID();
        when(armazenamento.existe("videos/" + videoId + "/frames.zip")).thenReturn(true);

        processador.processar(TestEventos.solicitado(videoId));

        ArgumentCaptor<EventoVideo> evento = ArgumentCaptor.forClass(EventoVideo.class);
        verify(publicador).publicar(evento.capture());
        assertThat(evento.getValue().tipo()).isEqualTo(TiposEvento.PROCESSADO);
        verify(armazenamento, never()).baixar(anyString(), any());
        verify(extrator, never()).extrair(any(), any());
    }

    @Test
    void falhaDefinitivaSobeERegistraAMetrica() {
        when(extrator.extrair(any(), any())).thenThrow(new VideoInvalidoException("corrompido"));
        EventoVideo solicitado = TestEventos.solicitado(UUID.randomUUID());

        assertThatThrownBy(() -> processador.processar(solicitado)).isInstanceOf(VideoInvalidoException.class);

        verify(armazenamento, never()).enviar(any(), anyString(), anyString());
        assertThat(pastaVazia()).isTrue();
        assertThat(metricas.get(ProcessadorDeVideo.METRICA_TEMPO).tag("resultado", "falha_definitiva").timer().count())
                .isEqualTo(1);
    }

    @Test
    void falhaDoS3SobeComoTemporaria() {
        doThrow(new ArmazenamentoException("S3 fora", null)).when(armazenamento).baixar(anyString(), any());
        EventoVideo solicitado = TestEventos.solicitado(UUID.randomUUID());

        assertThatThrownBy(() -> processador.processar(solicitado)).isInstanceOf(ArmazenamentoException.class);

        assertThat(metricas.get(ProcessadorDeVideo.METRICA_TEMPO).tag("resultado", "falha_temporaria").timer().count())
                .isEqualTo(1);
    }

    @Test
    void nomeSemExtensaoUsaMp4() {
        UUID videoId = UUID.randomUUID();
        EventoVideo semExtensao = new EventoVideo("1", TiposEvento.SOLICITADO, 1, null, videoId, "u", "e",
                "video", "videos/" + videoId + "/original", null, null, null, null, null, null);
        ArgumentCaptor<Path> destino = ArgumentCaptor.forClass(Path.class);
        when(extrator.extrair(any(), any())).thenReturn(List.of(Path.of("frame_0001.png")));

        processador.processar(semExtensao);

        verify(armazenamento).baixar(anyString(), destino.capture());
        assertThat(destino.getValue().getFileName()).hasToString("video.mp4");
    }

    private boolean pastaVazia() {
        try (Stream<Path> arquivos = Files.list(pastaTrabalho)) {
            return arquivos.findAny().isEmpty();
        } catch (java.io.IOException e) {
            throw new IllegalStateException(e);
        }
    }
}
