package br.com.fiapx.processor.processamento;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.ZipEntry;
import java.util.zip.ZipFile;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class CompactadorZipTest {

    @TempDir
    Path pasta;

    @Test
    void colocaCadaArquivoNaRaizDoZip() throws IOException {
        Path frame1 = Files.writeString(pasta.resolve("frame_0001.png"), "imagem 1");
        Path frame2 = Files.writeString(pasta.resolve("frame_0002.png"), "imagem 2");

        Path zip = new CompactadorZip().compactar(List.of(frame1, frame2), pasta.resolve("saida/frames.zip"));

        try (ZipFile arquivo = new ZipFile(zip.toFile())) {
            List<String> nomes = new ArrayList<>();
            arquivo.stream().map(ZipEntry::getName).forEach(nomes::add);
            assertThat(nomes).containsExactly("frame_0001.png", "frame_0002.png");
        }
    }

    @Test
    void falhaQuandoUmArquivoNaoExiste() {
        CompactadorZip compactador = new CompactadorZip();
        List<Path> arquivos = List.of(pasta.resolve("nao-existe.png"));
        Path destino = pasta.resolve("frames.zip");

        assertThatThrownBy(() -> compactador.compactar(arquivos, destino))
                .isInstanceOf(ProcessamentoException.class)
                .hasMessageContaining("Erro ao criar arquivo ZIP");
    }
}
