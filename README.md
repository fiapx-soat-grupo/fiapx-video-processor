# fiapx-video-processor

Worker do sistema de processamento de vídeos da **FIAP X** (Hackathon SOAT, Fase 5).

Consome os vídeos da fila, extrai as imagens com o ffmpeg (1 por segundo), gera o `.zip`, guarda no armazenamento de arquivos e publica o resultado (sucesso ou erro). Roda em várias réplicas para processar mais de um vídeo ao mesmo tempo.

> Em construção. A primeira versão do processamento está no `fiapx-video-api` (v0) e será movida para cá.
