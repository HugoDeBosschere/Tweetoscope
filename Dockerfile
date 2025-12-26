# --- build stage ---
FROM maven:3.9-eclipse-temurin-17 AS build
WORKDIR /src
COPY pom.xml .
COPY src ./src
COPY TestBases ./TestBases
# on compile ET on copie les dépendances dans target/dependency
RUN mvn -q -DskipTests clean package dependency:copy-dependencies
RUN ls -l target

# --- run stage ---
FROM eclipse-temurin:17-jre
WORKDIR /app
# jar de l'app
COPY --from=build /src/target/*.jar /app/app.jar
# dépendances dans /app/dependency
COPY --from=build /src/target/dependency/ /app/dependency/
# bases de test
COPY --from=build /src/TestBases /data