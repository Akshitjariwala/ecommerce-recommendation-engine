#!/bin/bash

API_URL="http://localhost:8080"

echo "Testing E-commerce Recommendation API..."
echo "========================================"

# Test health endpoint
echo "1. Testing health endpoint..."
curl -s "$API_URL/health" | jq '.' || echo "Health check failed"
echo ""

# Test user recommendations
echo "2. Testing user recommendations (User ID: 1)..."
curl -s "$API_URL/recommendations/user/1" | jq '.[0:3]' || echo "User recommendations failed"
echo ""

# Test similar items
echo "3. Testing similar items (Product ID: 1)..."
curl -s "$API_URL/recommendations/similar/1" | jq '.[0:3]' || echo "Similar items failed"
echo ""

echo "API testing completed!"
