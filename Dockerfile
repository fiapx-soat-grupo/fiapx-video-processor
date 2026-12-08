# Build em duas etapas: a imagem final nao carrega Maven nem codigo-fonte.
FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /app
COPY pom.xml ./
RUN mvn -B -q dependency:go-offline
COPY src ./src
RUN mvn -B -q clean package -DskipTests

FROM eclipse-temurin:21-jre-alpine
# O processamento chama o ffmpeg.
RUN apk add --no-cache ffmpeg \
    && addgroup -S fiapx && adduser -S fiapx -G fiapx
WORKDIR /app
COPY --from=build /app/target/video-processor-0.0.1-SNAPSHOT.jar app.jar
RUN mkdir -p /tmp/fiapx-processor && chown -R fiapx:fiapx /app /tmp/fiapx-processor
USER fiapx
EXPOSE 8081
# Limite de memoria pelo container (cgroup), nao pela maquina: importante com varios pods por no.
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75", "-jar", "/app/app.jar"]
