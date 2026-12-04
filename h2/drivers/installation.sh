#!/bin/bash
# Installs a Java runtime and the H2 JDBC driver jar for the H2 connector.
# The connector reads the jar from the path in the jar_path configuration value: /opt/h2/h2.jar

set -e

H2_VERSION="2.1.214"
H2_SHA1="d5c2005c9e3279201e12d4776c948578b16bf8b2"
H2_DIR="/opt/h2"

echo "Installing the Java runtime and curl..."
apt-get update
apt-get install -y openjdk-17-jre-headless curl
echo "Java runtime installed."

echo "Downloading the H2 JDBC jar ${H2_VERSION} from Maven Central..."
mkdir -p "${H2_DIR}"
curl -fL -o "${H2_DIR}/h2.jar" \
  "https://repo1.maven.org/maven2/com/h2database/h2/${H2_VERSION}/h2-${H2_VERSION}.jar"

echo "${H2_SHA1}  ${H2_DIR}/h2.jar" | sha1sum -c -
echo "H2 JDBC driver installed at ${H2_DIR}/h2.jar."
