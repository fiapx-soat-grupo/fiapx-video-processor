package br.com.fiapx.processor.processamento;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;

/**
 * Extrai as imagens do video com o ffmpeg, como no projeto base:
 * {@code ffmpeg -i <video> -vf fps=<n> -y <pasta>/frame_%04d.png}. Veio da v0 do video-api.
 * <p>
 * Diferenca da v0: separa os dois tipos de falha, porque o retry depende disso.
 * <ul>
 *   <li>ffmpeg terminou com erro ou nao gerou frame: o video e o problema, {@link VideoInvalidoException} (definitiva);</li>
 *   <li>ffmpeg nem executou (nao instalado, sem disco): problema de ambiente, {@link ProcessamentoException} (retentavel).</li>
 * </ul>
 */
public class ExtratorDeFrames {

    private final String comandoFfmpeg;
    private final int framesPorSegundo;

    public ExtratorDeFrames(String comandoFfmpeg, int framesPorSegundo) {
        this.comandoFfmpeg = comandoFfmpeg;
        this.framesPorSegundo = framesPorSegundo;
    }

    public List<Path> extrair(Path video, Path pastaDestino) {
        String saida;
        int codigo;
        try {
            Files.createDirectories(pastaDestino);
            Process processo = new ProcessBuilder(
                    comandoFfmpeg,
                    "-i", video.toString(),
                    "-vf", "fps=" + framesPorSegundo,
                    "-y",
                    pastaDestino.resolve("frame_%04d.png").toString())
                    .redirectErrorStream(true)
                    .start();
            // A saida precisa ser lida ate o fim: se o buffer encher, o ffmpeg trava.
            saida = new String(processo.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            codigo = processo.waitFor();
        } catch (IOException e) {
            throw new ProcessamentoException("Nao foi possivel executar o ffmpeg: " + e.getMessage(), e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ProcessamentoException("Processamento interrompido", e);
        }

        if (codigo != 0) {
            throw new VideoInvalidoException("Erro no ffmpeg (codigo " + codigo + "): " + ultimasLinhas(saida));
        }
        List<Path> frames = listarFrames(pastaDestino);
        if (frames.isEmpty()) {
            throw new VideoInvalidoException("Nenhum frame foi extraido do video");
        }
        return frames;
    }

    private static List<Path> listarFrames(Path pasta) {
        try (Stream<Path> arquivos = Files.list(pasta)) {
            return arquivos
                    .filter(arquivo -> arquivo.getFileName().toString().endsWith(".png"))
                    .sorted()
                    .toList();
        } catch (IOException e) {
            throw new ProcessamentoException("Erro ao listar os frames gerados", e);
        }
    }

    /** O ffmpeg escreve muito; para a mensagem de erro bastam as ultimas linhas. */
    private static String ultimasLinhas(String saida) {
        List<String> linhas = saida.lines().toList();
        return String.join("\n", linhas.subList(Math.max(0, linhas.size() - 3), linhas.size()));
    }
}
