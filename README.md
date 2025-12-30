# E-commerce Recommendation Engine

A scalable recommendation system built with Apache Spark MLlib and Scala, featuring collaborative filtering algorithms for product recommendations.

## Features

- **Collaborative Filtering**: ALS (Alternating Least Squares) algorithm for user-item recommendations
- **Real-time API**: REST endpoints built with Akka HTTP for getting recommendations
- **Scalable Architecture**: Built with Apache Spark for big data processing
- **Data Storage**: CSV-based storage with optional Cassandra integration
- **Containerized**: Docker setup for easy deployment

## Architecture

```
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   Data Source   │───▶│   Spark MLlib   │───▶│   File System   │
│  (Transactions) │    │      (ALS)      │    │   (CSV/Parquet) │
│                 │    │                 │    │                 │
└─────────────────┘    └─────────────────┘    └─────────────────┘
                                │
                                ▼
                       ┌─────────────────┐
                       │   REST API      │
                       │   (Akka HTTP)   │
                       └─────────────────┘
```

## Technologies

- **Apache Spark 3.4**: Distributed data processing
- **Spark MLlib**: ALS collaborative filtering
- **Scala 2.12**: Implementation language
- **Akka HTTP**: REST API framework
- **SBT**: Build tool
- **Docker**: Containerization

## Quick Start

### Prerequisites
- Java 8 or 11
- SBT 1.8+
- Docker (optional)

### Setup and Run

```bash
# Clone and setup
cd ecommerce-recommendation-engine
./scripts/setup.sh

# Or run manually:
sbt compile
sbt "run generate"  # Generate sample data
sbt "run train"     # Train the model

# Start the API server
sbt "runMain com.ecommerce.recommendation.api.RecommendationAPI"

# Test the API
./scripts/test_api.sh
```

## API Endpoints

- `GET /recommendations/user/{userId}` - Get recommendations for a user
- `GET /recommendations/similar/{productId}` - Get similar items
- `GET /health` - Health check

### Example Responses

**User Recommendations:**
```json
[
  {
    "userId": 1,
    "productId": 42,
    "name": "Product_42",
    "category": "Electronics",
    "price": 299.99,
    "score": 4.8,
    "rank": 1
  }
]
```

**Similar Items:**
```json
[
  {
    "productId": 15,
    "name": "Product_15",
    "category": "Electronics",
    "price": 199.99,
    "similarityScore": 0.92,
    "rank": 1
  }
]
```

## Dataset

The project generates synthetic e-commerce data with:
- **Users**: 1,000 users with demographics
- **Products**: 500 products across 7 categories
- **Interactions**: 50,000 user-product interactions (views, purchases, ratings)

## Model Performance

- **Algorithm**: ALS (Alternating Least Squares)
- **RMSE**: Typically < 1.0 on test set
- **Cold Start**: Handled with fallback strategies
- **Scalability**: Designed for millions of users/items

## Project Structure

```
ecommerce-recommendation-engine/
├── src/main/scala/com/ecommerce/recommendation/
│   ├── RecommendationApp.scala           # Main application
│   ├── data/DataGenerator.scala          # Synthetic data generation
│   ├── engine/CollaborativeFilteringEngine.scala  # ML engine
│   ├── api/RecommendationAPI.scala       # REST API
│   └── model/Models.scala                # Case classes
├── scripts/
│   ├── setup.sh                          # Setup script
│   └── test_api.sh                       # API testing
├── build.sbt                             # SBT build configuration
├── docker-compose.yml                    # Docker setup
└── README.md
```

## Development

### Running Different Modes

```bash
# Generate data only
sbt "run generate"

# Train model only
sbt "run train"

# Get recommendations for specific user
sbt "run recommend 123"

# Start API server
sbt "runMain com.ecommerce.recommendation.api.RecommendationAPI"
```

### Building JAR

```bash
sbt assembly
java -jar target/scala-2.12/ecommerce-recommendation-engine-assembly-1.0.jar
```

## Deployment

### Local Deployment
```bash
# Start all services with Docker Compose
docker-compose up -d

# Check logs
docker-compose logs -f
```

### Production Considerations
- Use Spark cluster (Standalone, YARN, or Kubernetes)
- Implement proper data storage (HDFS, S3, Cassandra)
- Add authentication and rate limiting
- Monitor with Spark UI and application metrics
- Implement model retraining pipeline
ecommerce-recommendation-engine
