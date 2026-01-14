# Analytics Service

## Project Overview
This is a Spring Boot application designed for analytics purposes. It leverages modern Java and Spring features.

*   **Framework:** Spring Boot 4.0.1
*   **Language:** Java 25
*   **Key Technologies:**
    *   Spring WebMVC (REST APIs)
    *   Spring for Apache Kafka (Messaging)
    *   Spring Cloud Circuit Breaker (Resilience4j)
    *   Spring Cache

## Building and Running

The project uses the Maven Wrapper, so you don't need to have Maven installed globally, but you do need a JDK 25 compatible environment.

### Build
To build the project and run tests:
```bash
./mvnw clean install
```

### Run
To run the application locally:
```bash
./mvnw spring-boot:run
```

### Tests
To execute the test suite:
```bash
./mvnw test
```

## Development Conventions

*   **Package Structure:** `dev.ricardodias.analytics`
*   **Configuration:** Main configuration is located in `src/main/resources/application.properties`.
*   **Java Version:** Ensure your IDE and local environment are configured for Java 25 features.
