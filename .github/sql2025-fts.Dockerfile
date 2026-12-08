ARG SQLSERVER_IMAGE=mcr.microsoft.com/mssql/server:2025-CU10-ubuntu-24.04
FROM ${SQLSERVER_IMAGE}
ARG MSSQL_PACKAGE_VERSION=17.0.5035.5-3

USER root
RUN printf '%s\n' \
      'deb [arch=amd64 signed-by=/usr/share/keyrings/microsoft-prod.gpg] https://packages.microsoft.com/ubuntu/24.04/mssql-server-2025 noble main' \
      > /etc/apt/sources.list.d/mssql-server-2025.list \
    && apt-get update \
    && ACCEPT_EULA=Y apt-get install -y --no-install-recommends \
         "mssql-server=${MSSQL_PACKAGE_VERSION}" "mssql-server-fts=${MSSQL_PACKAGE_VERSION}" \
    && apt-get clean
USER mssql
