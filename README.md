# sales-etl-test
Package to test ETL framework functionality (HDFS, PySpark)

Architecture:
sales-etl-test/
├── README.md                 # Project overview and setup
├── conf/
│   └── config.ini            # Configurations
├── input/                    # Test Input Data
│   ├── products.json
│   └── sales.csv
├── scripts/
│   ├── sales_etl_job_spark_api.py    # Transformations using Spark API to suit business requirements
│   └── sales_etl_job_spark_sql.py    # Same transformations but using Spark SQL instead
├── shell/
│   └── run_sales.sh          # Bash script that executes sales_etl_job_spark_api.py with suitable parameters
└── .gitignore
