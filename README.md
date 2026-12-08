# fiapx-video-processor

Worker do sistema de processamento de vídeos da **FIAP X** (Hackathon SOAT, Fase 5). Consome os vídeos do Kafka, extrai as imagens com o ffmpeg (1 por segundo), gera o `.zip`, guarda no S3 e publica o resultado.

## Fluxo

```
video.processamento.solicitado ──► [video-processor] ──► video.processamento.eventos
        (chave = videoId)            │  1. publica VideoProcessamentoIniciado
                                     │  2. baixa o vídeo do S3
                                     │  3. ffmpeg → frames → zip
                                     │  4. envia videos/<videoId>/frames.zip ao S3
                                     └  5. publica VideoProcessado
```

### Falhas: retry não bloqueante e DLT

```
solicitado ──falha temporária──► solicitado-retry-0 (10 s) ──► -retry-1 (30 s) ──► -retry-2 (90 s) ──► solicitado-dlt
     └──────────falha definitiva (vídeo corrompido, mensagem inválida)──────────────────────────────────┘
```

| Falha | Exemplo | Caminho |
|---|---|---|
| Temporária | S3 fora do ar, Kafka não confirmou, ffmpeg não executou | Tópicos de retry com espera crescente; esgotou → `-dlt` |
| Definitiva (`ErroDefinitivoException`) | Vídeo corrompido, nenhum frame, mensagem inválida | Direto para o `-dlt`, sem retry |

Toda mensagem que chega ao `-dlt` gera um `VideoProcessamentoFalhou` (motivo `DEFINITIVO` ou `TENTATIVAS_ESGOTADAS`): a API marca o vídeo como `ERRO` e o notification avisa o usuário. A mensagem fica no `-dlt` para análise e reprocessamento (script em `fiapx-infra/kafka`).

As esperas acontecem nos tópicos de retry: um vídeo com problema não atrasa os outros da partição principal.

### Garantias

- **Nada se perde:** o offset só é confirmado quando o processamento termina (`ack-mode: record`, sem auto commit). Se o pod cair no meio, outro consumidor do grupo pega a mensagem.
- **Processamento longo:** `max-poll-records: 1` e `max.poll.interval.ms` de 15 min. Sem isso, um vídeo grande faria o Kafka achar que o consumidor morreu e redistribuir a partição no meio do trabalho.
- **Idempotência:** a mensagem pode chegar mais de uma vez (entrega "pelo menos uma vez"). O zip tem chave determinística: se `videos/<videoId>/frames.zip` já existe, o vídeo não é processado de novo, só a conclusão é republicada.
- **Ordem por vídeo:** todos os eventos usam a chave `videoId`, então caem na mesma partição e chegam em ordem.
- **Escala:** cada pod processa `KAFKA_CONCORRENCIA` vídeos em paralelo (padrão 2). O máximo de consumidores ativos é o número de partições (6). No Kubernetes, o KEDA escala os pods pelo lag do tópico.

## Configuração

| Variável | Padrão | Para quê |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Broker |
| `KAFKA_CONCORRENCIA` | `2` | Vídeos em paralelo por pod |
| `KAFKA_PARTICOES` | `6` | Partições ao criar os tópicos (ambiente local) |
| `KAFKA_MAX_POLL_INTERVAL_MS` | `900000` | Tempo máximo de um vídeo antes do rebalanceamento |
| `RETRY_TENTATIVAS` | `4` | Tentativas no total (1 normal + 3 retries) |
| `RETRY_INTERVALO_INICIAL_MS` | `10000` | Primeira espera (multiplicada por 3 a cada retry) |
| `S3_BUCKET` | `fiapx-videos` | Bucket |
| `S3_ENDPOINT` | vazio (AWS) | `http://localhost:9000` para o MinIO |
| `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` | — | Credenciais do S3/MinIO |

## Métricas

`/actuator/prometheus` expõe:

- `fiapx_video_processamento_seconds` (tag `resultado`: `sucesso`, `falha_temporaria`, `falha_definitiva`): tempo por vídeo;
- `fiapx_video_frames`: frames por vídeo;
- métricas do consumidor e do produtor Kafka (`kafka_consumer_*`, `kafka_producer_*`), incluindo o lag.

## Como rodar

O ambiente completo (Kafka, MinIO, Postgres, API e este worker) sobe pelo `docker-compose` do [`fiapx-infra`](https://github.com/fiapx-soat-grupo/fiapx-infra).

Só o worker, com Kafka e MinIO já rodando:

```bash
S3_ENDPOINT=http://localhost:9000 AWS_ACCESS_KEY_ID=fiapx AWS_SECRET_ACCESS_KEY=fiapx-minio-local mvn spring-boot:run
```

## Testes

```bash
mvn verify
```

Inclui um teste de integração com Kafka **embutido** (não precisa de Docker) que cobre o fluxo feliz, a falha definitiva direto no DLT, a falha temporária retentada e a falha temporária que esgota as tentativas. O build quebra abaixo de 80% de cobertura.
