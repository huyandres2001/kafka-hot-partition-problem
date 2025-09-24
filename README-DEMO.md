# Kafka Hot Partition Problem Demo

This project demonstrates various solutions to handle the hot partition problem in Apache Kafka using Spring Boot and Spring Kafka.

## 🔥 The Hot Partition Problem

The hot partition problem occurs when certain keys (e.g., popular users, trending topics) generate disproportionate traffic, causing some partitions to receive much more data than others. This leads to:

- Uneven load distribution across partitions
- Performance bottlenecks on hot partitions
- Reduced overall system throughput
- Consumer lag on overloaded partitions

## 🚀 Quick Start

### 1. Start Kafka with KRaft Mode

```bash
# Start Kafka using Docker Compose
docker-compose up -d

# Verify Kafka is running
docker logs kafka

# Access Kafka UI at http://localhost:8080
```

### 2. Run the Demo

```bash
# Build and run the Spring Boot application
./mvnw spring-boot:run
```

The demo provides an interactive menu to explore different solutions:

1. **Baseline Demo** - Demonstrates the hot partition problem
2. **Composite Key Solution** - Uses compound keys for better distribution
3. **Custom Partitioner** - Intelligent load balancing
4. **Key Splitting** - Application-level splitting strategies
5. **Compare All Solutions** - Side-by-side comparison
6. **Metrics Analysis** - Detailed partition distribution analysis

## 💡 Implemented Solutions

### 1. Composite Key Strategy
- **File**: `CompositeKeyProducer.java`
- **Approach**: Combines userId with sessionId and time buckets
- **Key Format**: `userId:sessionId:timeBucket`
- **Benefits**: Simple implementation, maintains some ordering
- **Trade-offs**: Still dependent on session distribution

### 2. Custom Load Balancing Partitioner
- **File**: `LoadBalancingPartitioner.java`
- **Approach**: Intelligent partition selection based on load
- **Features**:
  - Automatic hot key detection
  - Dynamic partition load tracking
  - Backpressure for overloaded partitions
- **Benefits**: Self-balancing, minimal application changes
- **Trade-offs**: Slightly more complex, requires monitoring

### 3. Application-Level Key Splitting
- **File**: `KeySplittingProducer.java`
- **Strategies**:
  - **Dynamic Sharding**: Separate topics for very hot keys
  - **Session-Based Partitioning**: Groups by session and time windows
  - **Virtual Key Splitting**: Splits hot keys into virtual keys
- **Benefits**: Most flexible, handles extreme cases
- **Trade-offs**: Complex implementation, requires consumer coordination

## 📊 Metrics and Analysis

The demo includes comprehensive metrics collection:

- **Partition Distribution Analysis**: Shows message count per partition
- **Hot Partition Detection**: Identifies partitions with >25% of traffic
- **Coefficient of Variation**: Measures distribution balance (lower is better)
- **Balance Rating**: Overall quality assessment (Excellent/Good/Fair/Poor)

### Key Metrics Explained

- **CV < 0.1**: Excellent distribution
- **CV < 0.3**: Good distribution
- **CV < 0.5**: Fair distribution
- **CV >= 0.5**: Poor distribution (hot partitions likely)

## 🏗️ Architecture Overview

```
Producer Strategies:
├── BaselineProducer (Problem Demo)
│   └── Uses userId as partition key (creates hot partitions)
├── CompositeKeyProducer (Solution 1)
│   └── Uses userId:sessionId:timeBucket
├── CustomPartitionerProducer (Solution 2)
│   └── LoadBalancingPartitioner with intelligent routing
└── KeySplittingProducer (Solution 3)
    ├── Dynamic sharding to separate topics
    ├── Session-based partitioning
    └── Virtual key splitting

Monitoring:
└── PartitionMetricsCollector
    ├── Real-time partition load tracking
    ├── Hot partition detection
    └── Comparative analysis
```

## 🔧 Configuration

Key configuration in `application.properties`:

```properties
# Kafka Configuration
spring.kafka.bootstrap-servers=localhost:9092

# Demo Configuration
demo.topic.name=hot-partition-demo
demo.topic.partitions=8
demo.hot-user=user-12345
demo.message-count=10000
demo.hot-percentage=80
```

## 🎯 Demo Scenarios

### Scenario 1: Baseline Problem
- 80% of traffic from one user (user-12345)
- Demonstrates severe partition imbalance
- High coefficient of variation

### Scenario 2: Solutions Comparison
- Same traffic pattern applied to all solutions
- Side-by-side partition distribution analysis
- Performance metrics comparison

### Scenario 3: Real-World Simulation
- Mixed traffic patterns
- Multiple hot users
- Dynamic load changes

## 📈 Expected Results

| Solution | Hot Partitions | CV Score | Balance Rating | Use Case |
|----------|----------------|----------|----------------|----------|
| Baseline | 3-4 | >0.8 | Poor | Problem demo |
| Composite Key | 1-2 | 0.3-0.5 | Good | Simple cases |
| Custom Partitioner | 0-1 | 0.1-0.3 | Excellent | General purpose |
| Key Splitting | 0 | <0.1 | Excellent | Extreme cases |

## 🚦 Best Practices

1. **Start Simple**: Try composite keys before complex solutions
2. **Monitor Continuously**: Use partition metrics for early detection
3. **Consider Consumer Impact**: Ensure consumers can handle changed distribution
4. **Test Thoroughly**: Validate solutions with realistic traffic patterns
5. **Plan for Scale**: Consider partition count increases when needed

## 🔍 Troubleshooting

### Common Issues

1. **Topics not created**: Ensure Kafka is running and accessible
2. **Connection refused**: Check Kafka bootstrap servers configuration
3. **Partition metrics empty**: Run producers first to generate data
4. **Docker issues**: Verify Docker Compose setup and port availability

### Debug Commands

```bash
# Check Kafka topics
docker exec kafka kafka-topics.sh --bootstrap-server localhost:9092 --list

# Check partition details
docker exec kafka kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic hot-partition-demo

# Monitor consumer lag
docker exec kafka kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --all-groups
```

## 📚 Additional Resources

- [Spring Kafka Documentation](https://docs.spring.io/spring-kafka/reference/)
- [Apache Kafka Partitioning](https://kafka.apache.org/documentation/#design_partitioning)
- [Kafka Performance Tuning](https://kafka.apache.org/documentation/#tuning)

## 🤝 Contributing

1. Fork the repository
2. Create feature branch (`git checkout -b feature/new-solution`)
3. Add your solution implementation
4. Update demo runner to include new solution
5. Add tests and documentation
6. Submit pull request

## 📄 License

This project is for educational purposes and demonstrates Kafka hot partition solutions.