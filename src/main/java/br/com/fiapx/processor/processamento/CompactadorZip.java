package br.com.fiapx.processor.processamento;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;

/** Junta os frames num .zip, cada imagem na raiz. Veio da v0 do video-api. */
public class CompactadorZip {

    public Path compactar(List<Path> arquivos, Path zipDestino) {
        try {
            Files.createDirectories(zipDestino.toAbsolutePath().getParent());
            try (OutputStream saida = Files.newOutputStream(zipDestino);
                 ZipOutputStream zip = new ZipOutputStream(saida)) {
                for (Path arquivo : arquivos) {
                    zip.putNextEntry(new ZipEntry(arquivo.getFileName().toString()));
                    Files.copy(arquivo, zip);
                    zip.closeEntry();
                }
            }
            return zipDestino;
        } catch (IOException e) {
            throw new ProcessamentoException("Erro ao criar arquivo ZIP: " + e.getMessage(), e);
        }
    }
}
