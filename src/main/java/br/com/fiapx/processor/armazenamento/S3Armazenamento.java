package br.com.fiapx.processor.armazenamento;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import org.springframework.stereotype.Component;

import br.com.fiapx.processor.config.ProcessorProperties;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.core.sync.ResponseTransformer;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.S3Exception;

/** Implementacao com o AWS SDK v2. Toda falha do SDK vira {@link ArmazenamentoException} (retentavel). */
@Component
public class S3Armazenamento implements ArmazenamentoArquivos {

    private static final int NAO_ENCONTRADO = 404;

    private final S3Client s3;
    private final String bucket;

    public S3Armazenamento(S3Client s3, ProcessorProperties propriedades) {
        this.s3 = s3;
        this.bucket = propriedades.armazenamento().bucket();
    }

    @Override
    public boolean existe(String chave) {
        try {
            s3.headObject(HeadObjectRequest.builder().bucket(bucket).key(chave).build());
            return true;
        } catch (NoSuchKeyException e) {
            return false;
        } catch (S3Exception e) {
            if (e.statusCode() == NAO_ENCONTRADO) {
                return false;
            }
            throw new ArmazenamentoException("Erro ao consultar " + chave + " no S3", e);
        } catch (SdkException e) {
            throw new ArmazenamentoException("Erro ao consultar " + chave + " no S3", e);
        }
    }

    @Override
    public void baixar(String chave, Path destino) {
        try {
            Files.createDirectories(destino.toAbsolutePath().getParent());
            s3.getObject(GetObjectRequest.builder().bucket(bucket).key(chave).build(),
                    ResponseTransformer.toFile(destino));
        } catch (IOException | SdkException e) {
            throw new ArmazenamentoException("Erro ao baixar " + chave + " do S3", e);
        }
    }

    @Override
    public void enviar(Path arquivo, String chave, String contentType) {
        try {
            s3.putObject(PutObjectRequest.builder().bucket(bucket).key(chave).contentType(contentType).build(),
                    RequestBody.fromFile(arquivo));
        } catch (SdkException e) {
            throw new ArmazenamentoException("Erro ao enviar " + chave + " para o S3", e);
        }
    }
}
