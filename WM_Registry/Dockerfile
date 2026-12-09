FROM maven:3.9-eclipse-temurin-17 AS build
WORKDIR /app
COPY pom.xml .
COPY src ./src
RUN mvn -DskipTests package

FROM eclipse-temurin:17-jre
WORKDIR /app
COPY --from=build /app/target/wm-registry.jar app.jar
RUN mkdir -p /data
EXPOSE 8443
ENTRYPOINT ["java", "-jar", "app.jar"]
