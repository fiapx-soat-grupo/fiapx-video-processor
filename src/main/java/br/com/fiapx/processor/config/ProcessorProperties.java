package br.com.fiapx.processor.config;

import java.nio.file.Path;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Configuracao do worker (prefixo {@code fiapx}). Valores padrao no application.yml; no
 * Kubernetes, sobrescritos por variaveis de ambiente.
 */
@ConfigurationProperties(prefix = "fiapx")
public record ProcessorProperties(Topicos topicos, Retry retry, Processamento processamento,
                                  Armazenamento armazenamento) {

    /** Nomes dos topicos e quantas particoes criar quando o proprio servico cria o topico (ambiente local). */
    public record Topicos(String solicitado, String eventos, int particoes) {
    }

    /**
     * Retry nao bloqueante: cada tentativa vai para um topico de retry com espera crescente,
     * e depois da ultima a mensagem vai para o topico -dlt.
     */
    public record Retry(int tentativas, long intervaloInicialMs, double multiplicador, long intervaloMaximoMs) {
    }

    public record Processamento(String ffmpeg, int framesPorSegundo, Path pastaTrabalho) {
    }

    /** {@code endpoint} vazio usa o S3 da AWS; preenchido aponta para o MinIO. */
    public record Armazenamento(String bucket, String regiao, String endpoint) {
    }
}
