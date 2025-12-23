
#!/bin/bash

# Check for argument
if [ "$#" -lt 2 ]; then
    echo "Error: Need at least 2 parameters. Got $#"
    echo "Usage: $0 <YYYY-MM-DD> env('dev' or 'prod')"
    exit 1
fi

RUN_DATE="$1"
ENV=${2:-dev}

echo "Triggering sales_etl.py for $RUN_DATE in $ENV..."

# Run spark-submit inside spark-master container
docker exec spark-master spark-submit /opt/spark-apps/sales-etl-test/scripts/sales_etl_job_spark_api.py "$RUN_DATE" "$ENV"

echo "Job completed for $RUN_DATE in $ENV"
