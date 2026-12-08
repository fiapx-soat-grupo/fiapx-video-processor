package br.com.fiapx.processor.processamento;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Os testes que chamam o ffmpeg de verdade sao pulados se ele nao estiver instalado. */
class ExtratorDeFramesTest {

    @TempDir
    Path pasta;

    @Test
    void extraiUmFramePorSegundo() throws Exception {
        assumeTrue(ffmpegInstalado(), "ffmpeg nao encontrado no PATH");
        Path video = gerarVideoDeTeste(3);

        List<Path> frames = new ExtratorDeFrames("ffmpeg", 1).extrair(video, pasta.resolve("frames"));

        assertThat(frames).hasSizeBetween(3, 4);
        assertThat(frames.getFirst().getFileName()).hasToString("frame_0001.png");
    }

    @Test
    void videoCorrompidoEFalhaDefinitiva() throws IOException {
        assumeTrue(ffmpegInstalado(), "ffmpeg nao encontrado no PATH");
        Path falso = Files.writeString(pasta.resolve("falso.mp4"), "isto nao e um video");
        ExtratorDeFrames extrator = new ExtratorDeFrames("ffmpeg", 1);
        Path destino = pasta.resolve("frames");

        assertThatThrownBy(() -> extrator.extrair(falso, destino))
                .isInstanceOf(VideoInvalidoException.class)
                .isInstanceOf(ErroDefinitivoException.class)
                .hasMessageContaining("Erro no ffmpeg");
    }

    @Test
    void ffmpegAusenteEFalhaTemporaria() {
        ExtratorDeFrames extrator = new ExtratorDeFrames("ffmpeg-que-nao-existe", 1);
        Path video = pasta.resolve("video.mp4");
        Path destino = pasta.resolve("frames");

        assertThatThrownBy(() -> extrator.extrair(video, destino))
                .isInstanceOf(ProcessamentoException.class)
                .isNotInstanceOf(ErroDefinitivoException.class)
                .hasMessageContaining("Nao foi possivel executar o ffmpeg");
    }

    private Path gerarVideoDeTeste(int segundos) throws Exception {
        Path video = pasta.resolve("teste.mp4");
        Process processo = new ProcessBuilder("ffmpeg", "-f", "lavfi", "-i",
                "testsrc=duration=" + segundos + ":size=160x120:rate=10", "-y", video.toString())
                .redirectErrorStream(true).start();
        processo.getInputStream().readAllBytes();
        assertThat(processo.waitFor()).isZero();
        return video;
    }

    static boolean ffmpegInstalado() {
        try {
            Process processo = new ProcessBuilder("ffmpeg", "-version").redirectErrorStream(true).start();
            processo.getInputStream().readAllBytes();
            return processo.waitFor() == 0;
        } catch (IOException e) {
            return false;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }
}
