FROM quay.io/astronomer/astro-runtime:12.4.0

# dbt lives in its own virtualenv to avoid dependency conflicts with Airflow.
# Call the venv's pip directly instead of `source activate` (bash-only).
RUN python -m venv dbt_venv && \
    dbt_venv/bin/pip install --no-cache-dir "dbt-snowflake>=1.8,<1.10"
