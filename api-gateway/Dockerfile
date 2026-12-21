FROM maven:3.9.9-eclipse-temurin-21-alpine AS builder
WORKDIR /workspace
COPY pom.xml .
COPY platform-contracts ./platform-contracts
COPY platform-observability ./platform-observability
COPY api-gateway ./api-gateway
COPY catalog-service/pom.xml ./catalog-service/pom.xml
COPY inventory-service/pom.xml ./inventory-service/pom.xml
COPY checkout-service/pom.xml ./checkout-service/pom.xml
COPY notification-service/pom.xml ./notification-service/pom.xml
COPY ops-service/pom.xml ./ops-service/pom.xml
RUN --mount=type=cache,target=/root/.m2 mvn -B -pl api-gateway -am -Dmaven.test.skip=true package

FROM eclipse-temurin:21-jre-alpine
RUN addgroup -S blinkut && adduser -S blinkut -G blinkut
WORKDIR /app
COPY --from=builder /workspace/api-gateway/target/api-gateway-*.jar app.jar
USER blinkut
EXPOSE 8080
HEALTHCHECK --interval=10s --timeout=3s --retries=10 --start-period=20s \
  CMD wget -q -O - http://127.0.0.1:8080/actuator/health | grep -q '"status":"UP"' || exit 1
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75.0", "-jar", "app.jar"]
