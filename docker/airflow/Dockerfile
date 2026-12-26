FROM docker:27-cli AS docker_cli

FROM apache/airflow:2.10.5-python3.12

USER root

COPY --from=docker_cli /usr/local/bin/docker /usr/local/bin/docker

USER airflow