Telecom Subscriber Usage & Churn Analytics

1. Project Overview
This is an end-to-end Data Engineering and Analytics project developed using Databricks, Python, PySpark, SQL and Delta Lake.

The project analyses telecom subscriber behaviour, customer churn, usage patterns, revenue and customer support performance.

The primary objective is to identify factors associated with customer churn and provide actionable business insights to improve customer retention.

2. Business Problem

Telecom companies face challenges in retaining customers.

Customers may leave because of:

- Poor network quality.
- High pricing.
- Competitor offers.
- Poor customer service.
- Relocation.

This project analyses subscriber information, usage records and support tickets to understand customer behaviour and churn patterns.

3. Technologies Used

- Databricks
- Python
- PySpark
- SQL
- Delta Lake
- Auto Loader
- Lakeflow Spark Declarative Pipelines
- Databricks Workflows
- Databricks AI/BI Dashboard

4. Dataset Description

Four CSV datasets were used:

1. plans.csv – Contains mobile plan information.
2. subscribers.csv – Contains subscriber details and churn status.
3. usage.csv – Contains monthly data, voice and SMS usage.
4. tickets.csv – Contains customer support ticket information.

5. Data Engineering Architecture

The project follows Medallion Architecture.

Bronze Layer

- Ingested raw CSV datasets.
- Preserved original source information.
- Stored raw records in Delta tables.
- Captured ingestion metadata.

Silver Layer

- Performed data cleaning and standardization.
- Handled missing and duplicate values.
- Converted data types.
- Validated business rules.
- Separated valid and rejected records.

Gold Layer

Created four analytical tables:

- gold_churn_summary
- gold_usage_summary
- gold_ticket_summary
- gold_churn_drivers

These tables provide business-ready information for reporting.

6. Key Business Metrics

- Total subscribers.
- Active subscribers.
- Churned subscribers.
- Churn rate.
- Average Revenue Per User (ARPU).
- Total data consumption.
- Dropped calls.
- Total support tickets.
- Average ticket resolution time.
- Escalated tickets.

7. Dashboard Development

The project dashboard contains three pages.

Page 1: Churn Overview

- Total subscribers.
- Churned subscribers.
- Churn rate.
- Active subscribers.
- Churn by region and plan.
- Churn reasons.

Page 2: Usage and Revenue

- Monthly revenue.
- ARPU.
- Data consumption.
- Dropped calls.
- Usage by plan type.
- Revenue by region.

Page 3: Support and Churn Drivers

- Total support tickets.
- Average resolution hours.
- Escalated tickets.
- Tickets by category.
- Churn by ticket frequency.
- Churn by network quality.

8. Key Business Insights

Based on the supplied dataset:

- Total valid subscribers: 857.
- Active subscribers: 705.
- Churned subscribers: 152.
- Overall churn rate: 17.74%.
- Chennai recorded the highest churn rate at 27.11%.
- Poor network quality was associated with a higher churn rate.
- Subscribers with three or more tickets had a churn rate of 36.75%.
- Total revenue was 2,695,923.73.
- Total support tickets were 1,239.

9. Business Benefits

This project helps telecom companies:

- Identify customer churn patterns.
- Understand customer complaints.
- Monitor network performance.
- Analyse revenue and usage.
- Identify high-risk customer segments.
- Improve customer retention strategies.

10. Conclusion

The Subscriber Usage & Churn Analytics project demonstrates an end-to-end data engineering workflow using Databricks.

By implementing Bronze, Silver and Gold layers, the project transforms raw telecom data into structured and business-ready analytical datasets.

The final dashboard provides meaningful insights into subscriber behaviour, revenue generation, network quality and customer support performance.

The project demonstrates practical skills in data ingestion, data transformation, data quality management, SQL analytics and dashboard development.
