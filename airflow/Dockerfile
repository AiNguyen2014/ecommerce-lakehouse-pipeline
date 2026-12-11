
FROM apache/airflow:3.3.1 AS airflow-base

USER airflow

RUN pip install --no-cache-dir \
    "apache-airflow[fab]==${AIRFLOW_VERSION}" \
    "pendulum==3.1.0"

# Extend the deployed FAB image; preserve auth/metadata dependencies.
FROM lakehouse-airflow:3.3.1-fab AS crawler-runtime
USER root
RUN python -m venv /opt/crawler-venv && chown -R airflow:0 /opt/crawler-venv
COPY requirements-crawlers.lock.txt /tmp/requirements-crawlers.lock.txt
USER airflow
RUN /opt/crawler-venv/bin/python -m pip install --no-cache-dir -r /tmp/requirements-crawlers.lock.txt
ENV PYTHONDONTWRITEBYTECODE=1

# Opt in before browser-source pilots; HTTP pilot does not install Chromium.
FROM crawler-runtime AS crawler-browser-runtime
USER root
RUN /opt/crawler-venv/bin/python -m playwright install-deps chromium \
    && mkdir -p /opt/playwright && chown airflow:0 /opt/playwright
USER airflow
ENV PLAYWRIGHT_BROWSERS_PATH=/opt/playwright
RUN /opt/crawler-venv/bin/python -m playwright install chromium
