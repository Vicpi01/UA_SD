FROM maven:3.9-eclipse-temurin-17 AS build
WORKDIR /app
COPY pom.xml .
COPY src ./src
RUN mvn -DskipTests package

FROM eclipse-temurin:17-jre
WORKDIR /app
COPY --from=build /app/target/wm-weather.jar /app/wm-weather.jar
ENTRYPOINT ["java", "-jar", "/app/wm-weather.jar"]
