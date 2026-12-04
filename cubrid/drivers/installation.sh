#!/bin/bash
# Installs a Java runtime and the CUBRID JDBC driver jar for the CUBRID connector.
# The connector reads the jar from the path in the jdbc_jar configuration value: /opt/cubrid/cubrid_jdbc.jar

set -e

CUBRID_JDBC_VERSION="11.3.2.0053"
CUBRID_JDBC_SHA1="53d9adaad1979b09d6055d2ece84ebea918bc169"
CUBRID_DIR="/opt/cubrid"

echo "Installing the Java runtime and curl..."
apt-get update
apt-get install -y openjdk-17-jre-headless curl
echo "Java runtime installed."

echo "Downloading the CUBRID JDBC jar ${CUBRID_JDBC_VERSION} from Maven Central..."
mkdir -p "${CUBRID_DIR}"
curl -fL -o "${CUBRID_DIR}/cubrid_jdbc.jar" \
  "https://repo1.maven.org/maven2/org/cubrid/cubrid-jdbc/${CUBRID_JDBC_VERSION}/cubrid-jdbc-${CUBRID_JDBC_VERSION}.jar"

echo "${CUBRID_JDBC_SHA1}  ${CUBRID_DIR}/cubrid_jdbc.jar" | sha1sum -c -
echo "CUBRID JDBC driver installed at ${CUBRID_DIR}/cubrid_jdbc.jar."
