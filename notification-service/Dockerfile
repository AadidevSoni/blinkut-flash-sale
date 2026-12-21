FROM maven:3.9.9-eclipse-temurin-21-alpine AS builder
WORKDIR /workspace
COPY pom.xml .
COPY platform-contracts ./platform-contracts
COPY platform-observability ./platform-observability
COPY notification-service ./notification-service
COPY api-gateway/pom.xml ./api-gateway/pom.xml
COPY catalog-service/pom.xml ./catalog-service/pom.xml
COPY inventory-service/pom.xml ./inventory-service/pom.xml
COPY checkout-service/pom.xml ./checkout-service/pom.xml
COPY ops-service/pom.xml ./ops-service/pom.xml
RUN --mount=type=cache,target=/root/.m2 mvn -B -pl notification-service -am -Dmaven.test.skip=true package

FROM eclipse-temurin:21-jre-alpine
RUN addgroup -S blinkut && adduser -S blinkut -G blinkut
WORKDIR /app
COPY --from=builder /workspace/notification-service/target/notification-service-*.jar app.jar
USER blinkut
EXPOSE 8084
HEALTHCHECK --interval=10s --timeout=3s --retries=10 --start-period=25s \
  CMD wget -q -O - http://127.0.0.1:8084/actuator/health | grep -q '"status":"UP"' || exit 1
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75.0", "-jar", "app.jar"]
