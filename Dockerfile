FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /app
COPY pom.xml .
COPY src src
RUN mvn -q package dependency:copy-dependencies -DincludeScope=runtime
COPY service/kafka-pom.xml /broker/pom.xml
RUN mvn -q -f /broker/pom.xml dependency:copy-dependencies -DincludeScope=runtime
FROM eclipse-temurin:21-jre
WORKDIR /app
COPY --from=build /app/target/classes classes
COPY --from=build /app/target/dependency lib
COPY db db
COPY --from=build /broker/target/dependency broker
COPY service service
USER 10001
ENV PORT=8080
EXPOSE 8080
ENTRYPOINT ["bash","service/start.sh"]
