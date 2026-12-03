# One image for coordinator and worker; MODULE picks which jar runs.
FROM node:20-alpine AS ui
WORKDIR /ui
COPY dashboard/package.json dashboard/package-lock.json* ./
RUN npm install --silent
COPY dashboard/ ./
RUN npm run build

FROM maven:3.9-eclipse-temurin-17 AS build
WORKDIR /src
COPY pom.xml .
COPY engine-core/pom.xml engine-core/
COPY coordinator/pom.xml coordinator/
COPY worker/pom.xml worker/
COPY bench/pom.xml bench/
RUN mvn -q -B dependency:go-offline -DskipTests || true
COPY engine-core engine-core
COPY coordinator coordinator
COPY worker worker
COPY bench bench
RUN mvn -q -B package -DskipTests

FROM eclipse-temurin:17-jre
WORKDIR /app
COPY --from=build /src/coordinator/target/coordinator-0.1.0.jar coordinator.jar
COPY --from=build /src/worker/target/worker-0.1.0.jar worker.jar
COPY --from=build /src/bench/target/bench-0.1.0.jar bench.jar
COPY --from=ui /ui/dist /app/static
ENV MODULE=coordinator STATIC_DIR=file:/app/static/
ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -jar /app/$MODULE.jar \"$@\"", "--"]
