package br.com.fiapx.processor.armazenamento;

import java.nio.file.Path;

/** Onde ficam o video original e o zip gerado (S3 na AWS, MinIO no ambiente local). */
public interface ArmazenamentoArquivos {

    boolean existe(String chave);

    /** Baixa o objeto para {@code destino}, que nao pode existir ainda. */
    void baixar(String chave, Path destino);

    void enviar(Path arquivo, String chave, String contentType);
}
