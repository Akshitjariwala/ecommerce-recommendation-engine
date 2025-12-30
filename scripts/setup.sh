#!/bin/bash

echo "Setting up E-commerce Recommendation Engine..."

# Create necessary directories
mkdir -p data models logs

# Check if SBT is installed
if ! command -v sbt &> /dev/null; then
    echo "SBT is not installed. Please install SBT first:"
    echo "  macOS: brew install sbt"
    echo "  Ubuntu: sudo apt-get install sbt"
    exit 1
fi

# Check if Docker is installed
if ! command -v docker &> /dev/null; then
    echo "Docker is not installed. Please install Docker first."
    exit 1
fi

echo "Compiling Scala project..."
sbt compile

echo "Generating sample data..."
sbt "run generate"

echo "Training recommendation model..."
sbt "run train"

echo "Setup completed successfully!"
echo ""
echo "To start the API server:"
echo "  sbt 'runMain com.ecommerce.recommendation.api.RecommendationAPI'"
echo ""
echo "To get recommendations for a user:"
echo "  curl http://localhost:8080/recommendations/user/1"
