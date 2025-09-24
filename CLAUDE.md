# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview
This is a Spring Boot 3.5.6 application demonstrating Apache Kafka integration using Spring Kafka. The project is a minimal setup with Java 21 and Maven for build management.

## Key Technologies
- **Spring Boot 3.5.6** - Main application framework
- **Spring Kafka** - Kafka integration and messaging
- **Java 21** - Programming language version
- **Maven 3.9.11** - Build tool and dependency management
- **JUnit 5** - Testing framework

## Build Commands
```bash
# Build the project
./mvnw clean compile

# Run tests
./mvnw test

# Package the application
./mvnw clean package

# Run the application
./mvnw spring-boot:run

# Clean build artifacts
./mvnw clean
```

## Project Structure
```
src/
├── main/
│   ├── java/com/example/springkafkademo/
│   │   └── SpringKafkaDemoApplication.java    # Main application class
│   └── resources/
│       └── application.properties             # Application configuration
└── test/
    └── java/com/example/springkafkademo/
        └── SpringKafkaDemoApplicationTests.java   # Basic context test
```

## Architecture Notes
- Standard Spring Boot application structure with `@SpringBootApplication` annotation
- Minimal configuration in `application.properties` (currently only contains application name)
- Maven wrapper (`./mvnw`) is available for consistent builds across environments
- Uses Spring Boot's auto-configuration for Kafka setup
- Test setup includes both `spring-boot-starter-test` and `spring-kafka-test` dependencies

## Development Workflow
- Use Maven wrapper (`./mvnw`) instead of global Maven installation
- Application runs on default Spring Boot port (8888) unless configured otherwise
- Kafka configuration will need to be added to `application.properties` for actual Kafka connectivity
- Current implementation is a skeleton - producers, consumers, and message handling need to be implemented