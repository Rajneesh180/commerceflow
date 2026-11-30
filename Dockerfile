FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /app
COPY pom.xml .
COPY src src
RUN mvn -q package dependency:copy-dependencies -DincludeScope=runtime
FROM eclipse-temurin:21-jre
WORKDIR /app
COPY --from=build /app/target/classes classes
COPY --from=build /app/target/dependency lib
COPY db db
COPY service/sample.tsv service/sample.tsv
USER 10001
ENV PORT=8080
EXPOSE 8080
ENTRYPOINT ["java","-XX:MaxRAMPercentage=55","-cp","classes:lib/*","commerceflow.HostedReplay"]
