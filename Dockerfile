# Use JDK 21 base image
FROM eclipse-temurin:21-jdk AS builder

WORKDIR /app

# Copy everything and build the app
COPY . .

RUN chmod +x ./mvnw && ./mvnw -DskipTests clean install

# Use a smaller JDK 21 image for running
FROM eclipse-temurin:21-jdk

WORKDIR /app

COPY --from=builder /app/target/lakbay-consumer-service-0.0.1-SNAPSHOT.jar ./lakbay-consumer-service.jar

EXPOSE 8080

ENTRYPOINT ["java", "-jar", "lakbay-consumer-service.jar"]
