# syntax=docker/dockerfile:1
FROM gradle:8.10-jdk17 AS build
WORKDIR /workspace
COPY contracts ./contracts
COPY collector ./collector
WORKDIR /workspace/collector
RUN --mount=type=cache,target=/home/gradle/.gradle gradle build -x test --no-daemon

FROM eclipse-temurin:17-jre
WORKDIR /app
COPY --from=build /workspace/collector/build/libs/*.jar app.jar
ENTRYPOINT ["java", "-jar", "app.jar"]
