 <a id="top"></a>
# 📨 Kafka Testing – Messaging Automation Testing Framework

![Java](https://img.shields.io/badge/Java-17-orange?logo=openjdk)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-4.x-black?logo=apachekafka)
![Testcontainers](https://img.shields.io/badge/Testcontainers-2.x-blue?logo=docker)
![TestNG](https://img.shields.io/badge/TestNG-testing-red)
![Maven](https://img.shields.io/badge/Maven-build-blue?logo=apachemaven)
![AssertJ](https://img.shields.io/badge/AssertJ-Assertions-green)
![Logback](https://img.shields.io/badge/Logback-Logging-orange)

> **Note 1:** Kafka infrastructure is provisioned dynamically using Testcontainers and Docker.

> **Note 2:** This project is part of my personal QA Automation portfolio.

## Table of Contents

- [Overview](#overview)
- [Tech Stack](#tech-stack)
- [Framework Features](#framework-features)
- [Framework Architecture](#framework-architecture)
- [Test Execution](#test-execution)
- [Reports and Logging](#reports-and-logging)
- [Conclusion](#conclusion)

---

## 📖 Overview

This project is a **Kafka Messaging Testing Automation Framework** built using **Java, Apache Kafka, Testcontainers, TestNG, Maven, AssertJ, Logback,** and **Extent Reports**.

The framework focuses on validating Kafka broker availability and message exchange between producers and consumers.

Kafka runs inside a **Docker container managed by Testcontainers**, allowing the test environment to be provisioned automatically without requiring a manually configured Kafka installation.

The framework covers the following testing areas:

- Kafka Broker Availability
- Message Production and Consumption
- Message Payload Integrity
- Message Key Preservation
- Message Ordering Within a Partition
- Message Delivery With Null Keys

---

## 🛠️ Tech Stack

| Technology | Purpose |
|------------|---------|
| Java 17 | Programming language |
| Apache Kafka | Distributed messaging platform |
| Testcontainers | Kafka container provisioning and lifecycle management |
| Docker | Container runtime |
| TestNG | Test execution and lifecycle management |
| AssertJ | Fluent assertions |
| Maven | Dependency and build management |
| Extent Reports | Test execution reporting |
| Logback | Logging and execution tracking |
| SLF4J | Logging abstraction |

---

## ✨ Framework Features

- **Containerized Kafka Environment:** Automatically starts and stops a Kafka broker using **Testcontainers.**
- **Automated Resource Management:** Manages Kafka container lifecycle at suite level.
- **Producer and Consumer Configuration:** Separate configuration classes for Kafka producers and consumers.
- **Message Validation:** Verifies message payloads, keys, ordering, and delivery behavior.
- **Test Suite Execution:** Supports selective execution through TestNG groups.
- **Test Reporting:** Generates execution reports using Extent Reports.
- **Execution Logging:** Structured console and file logging using Logback and SLF4J.
- **Maven Integration:** Controls test execution through Maven command-line parameters.

---

<a id="framework-architecture"></a>
## 🏗️ Framework Architecture

The framework is organized into dedicated packages, each with a clear responsibility to improve maintainability, reusability, and separation of concerns.

| Package / Layer | Purpose |
|-----------------|---------|
| Config | Holds Kafka producer and consumer configurations |
| Producer | Handles Kafka message publishing |
| Consumer | Handles Kafka message subscription and consumption |
| Model | Defines the Kafka message data model |
| Base | Provides shared test setup, teardown, and lifecycle logging |
| Test Data | Centralizes reusable test data |
| Tests | Contains broker configuration and producer-consumer test cases |
| Utils | Provides Kafka helper methods and shared utilities |
| Reporting | Handles TestNG report integration |

---

## 🚀 Test Execution

### Prerequisites

Before running the tests, make sure you have:

- Java 17 or later
- Maven
- Docker Desktop installed and running

### Run All Tests

```bash
# All Tests 
mvn clean test
```

### Run Specific Test Suites

```bash
# Smoke Tests
mvn clean test -DtestSuite=Smoke

# Functional Tests
mvn clean test -DtestSuite=Functional
```

Test execution is controlled through Maven properties and TestNG groups.

---

## 📊 Reports and Logging

### Reports

Test execution reports are generated using Extent Reports and located in the `reports/` directory.

<details>
<summary>📊 <strong>Report Preview</strong></summary>

<br>

![Extent Report](docs/report-preview.jpg)

</details>

### Logs

Execution logs are generated using Logback and SLF4J and located in the `logs/` directory.

<details>
<summary>📝 <strong>Logs Preview</strong></summary>

<br>

![Logs Preview](docs/loggs-preview.png)

</details>

---

## 📝 Conclusion

The main focus of this project was to demonstrate a practical understanding of **Apache Kafka messaging concepts and backend test automation**.

It provides hands-on experience with Kafka producers and consumers, message validation, broker configuration, containerized test infrastructure, and automated test execution.

The project also demonstrates how **Testcontainers** can be used to create isolated and reproducible testing environments without requiring a permanently running Kafka installation.

---

**Author:** [DoruSQA](https://github.com/DoruSQA) | [LinkedIn](https://www.linkedin.com/in/sava-doru/)

<p align="right"><a href="#top">Back to Top</a></p>