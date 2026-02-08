#!/bin/bash
set -e

echo "Testing environment setup..."
echo ""

echo "Java:"
java -version
echo ""

echo "Maven:"
mvn -version
echo ""

echo "Docker:"
docker --version
docker compose version
echo ""

echo "✅ All tools are working!"
echo ""
echo "Next steps:"
echo "  Maven:"
mvn clean package
echo "  Docker:"
docker compose up -d zookeeper kafka kafka-ui
echo "  Spring boot run:"
mvn spring-boot:run
