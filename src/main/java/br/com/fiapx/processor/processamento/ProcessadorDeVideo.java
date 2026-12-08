package br.com.fiapx.processor.processamento;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import java.util.stream.Stream;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import br.com.fiapx.processor.armazenamento.ArmazenamentoArquivos;
import br.com.fiapx.processor.config.ProcessorProperties;
import br.com.fiapx.processor.evento.EventoVideo;
import br.com.fiapx.processor.evento.PublicadorEventos;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;

/**
 * Uma tentativa de processamento de um video: baixa do S3, extrai os frames, gera o zip, envia o
 * zip para o S3 e publica {@code VideoProcessado}.
 * <p>
 * <b>Idempotente:</b> o Kafka entrega "pelo menos uma vez", entao a mesma mensagem pode chegar de
 * novo (pod caiu antes do commit, rebalanceamento). O zip tem chave deterministica
 * ({@code videos/<videoId>/frames.zip}): se ele ja existe, o trabalho ja foi feito e so o evento de
 * conclusao e republicado.
 * <p>
 * Excecoes sobem para o listener, que decide o caminho: {@link ErroDefinitivoException} vai direto
 * para o -dlt; as demais passam pelos topicos de retry.
 */
@Service
public class ProcessadorDeVideo {

    private static final Logger log = LoggerFactory.getLogger(ProcessadorDeVideo.class);
    static final String METRICA_TEMPO = "fiapx.video.processamento";
    static final String METRICA_FRAMES = "fiapx.video.frames";

    private final ArmazenamentoArquivos armazenamento;
    private final ExtratorDeFrames extrator;
    private final CompactadorZip compactador;
    private final PublicadorEventos publicador;
    private final MeterRegistry metricas;
    private final Path pastaTrabalho;
    private final String instancia;

    public ProcessadorDeVideo(ArmazenamentoArquivos armazenamento, ExtratorDeFrames extrator,
                              CompactadorZip compactador, PublicadorEventos publicador, MeterRegistry metricas,
                              ProcessorProperties propriedades) {
        this.armazenamento = armazenamento;
        this.extrator = extrator;
        this.compactador = compactador;
        this.publicador = publicador;
        this.metricas = metricas;
        this.pastaTrabalho = propriedades.processamento().pastaTrabalho();
        this.instancia = nomeDaInstancia();
    }

    public void processar(EventoVideo solicitado) {
        String chaveZip = chaveDoZip(solicitado.videoId());
        if (armazenamento.existe(chaveZip)) {
            log.info("video_ja_processado videoId={} - republicando a conclusao", solicitado.videoId());
            publicador.publicar(solicitado.processado(chaveZip, null, null, instancia));
            return;
        }

        publicador.publicar(solicitado.iniciado(instancia));
        Timer.Sample cronometro = Timer.start(metricas);
        long inicio = System.nanoTime();
        // Pasta unica por tentativa: duas tentativas do mesmo video nunca dividem arquivos.
        Path pasta = pastaTrabalho.resolve(solicitado.videoId() + "-" + UUID.randomUUID());
        try {
            Path video = pasta.resolve("video" + extensao(solicitado.nomeArquivo()));
            armazenamento.baixar(solicitado.objetoVideo(), video);

            List<Path> frames = extrator.extrair(video, pasta.resolve("frames"));
            Path zip = compactador.compactar(frames, pasta.resolve("frames.zip"));
            armazenamento.enviar(zip, chaveZip, "application/zip");

            long duracaoMs = (System.nanoTime() - inicio) / 1_000_000;
            publicador.publicar(solicitado.processado(chaveZip, frames.size(), duracaoMs, instancia));
            cronometro.stop(timer("sucesso"));
            metricas.summary(METRICA_FRAMES).record(frames.size());
            log.info("video_processado videoId={} frames={} duracaoMs={}", solicitado.videoId(), frames.size(), duracaoMs);
        } catch (RuntimeException e) {
            cronometro.stop(timer(e instanceof ErroDefinitivoException ? "falha_definitiva" : "falha_temporaria"));
            throw e;
        } finally {
            apagarPasta(pasta);
        }
    }

    static String chaveDoZip(UUID videoId) {
        return "videos/" + videoId + "/frames.zip";
    }

    private Timer timer(String resultado) {
        return Timer.builder(METRICA_TEMPO)
                .description("Tempo de processamento de um video (download, ffmpeg, zip e upload)")
                .tag("resultado", resultado)
                .publishPercentileHistogram()
                .register(metricas);
    }

    private static String extensao(String nomeArquivo) {
        if (nomeArquivo == null || nomeArquivo.lastIndexOf('.') < 0) {
            return ".mp4";
        }
        return nomeArquivo.substring(nomeArquivo.lastIndexOf('.')).toLowerCase(Locale.ROOT);
    }

    private static String nomeDaInstancia() {
        String hostname = System.getenv("HOSTNAME");
        return hostname == null || hostname.isBlank() ? "local" : hostname;
    }

    private static void apagarPasta(Path pasta) {
        if (!Files.exists(pasta)) {
            return;
        }
        try (Stream<Path> arquivos = Files.walk(pasta)) {
            arquivos.sorted(Comparator.reverseOrder()).forEach(arquivo -> {
                try {
                    Files.deleteIfExists(arquivo);
                } catch (IOException e) {
                    log.warn("Nao foi possivel apagar {}", arquivo);
                }
            });
        } catch (IOException e) {
            log.warn("Nao foi possivel apagar a pasta de trabalho {}", pasta);
        }
    }
}
