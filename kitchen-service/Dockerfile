# Build the jar first on your machine: ./mvnw -q package -DskipTests
# There is no Maven inside this image on purpose: copying a ready jar is fast and simple.
FROM eclipse-temurin:21-jre-alpine

# Don't run as root inside the container.
RUN addgroup -S app && adduser -S app -G app
USER app
WORKDIR /app

COPY target/kitchen-service.jar app.jar

EXPOSE 9003
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
