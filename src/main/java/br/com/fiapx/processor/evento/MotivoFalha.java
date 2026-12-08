package br.com.fiapx.processor.evento;

/** Por que o processamento terminou em falha. */
public enum MotivoFalha {

    /** O proprio video nao serve (corrompido, sem frames): tentar de novo nao adianta. */
    DEFINITIVO,

    /** Falha temporaria (S3, Kafka) que persistiu em todas as tentativas. */
    TENTATIVAS_ESGOTADAS
}
