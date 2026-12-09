Group 31 – Assignment 1

Telecom Customer Churn Analysis

1. Introduction

Hello everyone. We are Group 31, and our project is Telecom Customer Churn Analysis.

The main objective of this project is to understand why telecom customers leave a service provider.

We have worked on data preprocessing, exploratory data analysis, DataOps automation using Prefect Cloud, and API integration.

2. Business Understanding

Customer churn is a major challenge for telecom companies.

Our goal is to identify the factors that influence customers to leave, such as:

* Customer tenure
* Monthly charges
* Contract type
* Payment method
* Internet and support services

These insights can help companies improve customer retention.

3. Data Ingestion

We used the Telco Customer Churn dataset from Kaggle.

The dataset contains:

* 7,043 customer records
* 21 columns
* Churn as the target variable

We loaded the dataset into Python using Pandas for further analysis.

4. Data Preprocessing

First, we performed basic data checks, including:

* Dataset statistics
* Data types
* Missing-value analysis
* Duplicate-record checks

We found 11 missing values in the TotalCharges column and handled them using median imputation.

We also applied MinMax scaling and StandardScaler to numerical columns.

5. Exploratory Data Analysis (EDA)

Next, we performed exploratory data analysis to understand customer behaviour.

Some important findings were:

* Around 26.54% of customers had churned.
* Month-to-month contract customers had a higher churn rate.
* Customers with shorter tenure were more likely to leave.
* Customers paying higher monthly charges showed a higher churn rate.
* Customers without technical support had a higher churn rate.

We also performed correlation analysis, categorical relationship analysis, binning, encoding, and feature importance analysis.

We tested Logistic Regression and Random Forest models to evaluate how well the available features could distinguish churned customers.

6. Business Insights

Based on our analysis, we identified some important insights:

* Encourage customers to choose long-term contracts.
* Focus on retaining new customers.
* Review pricing for customers with higher monthly charges.
* Improve technical support services.
* Encourage automatic payment methods.

These actions may help reduce customer churn.

7. DataOps Automation Using Prefect

After completing the analysis, we automated the data pipeline using Prefect Cloud.

Our pipeline contains 13 tasks covering preprocessing, analysis, and reporting.

This helps us execute the workflow automatically instead of running every step manually.

8. Deployment and Scheduling

We created a Prefect deployment named telco-churn-every-2-min.

We configured it to run every two minutes using the cron schedule:

*/2 * * * *

We used flow.serve() to keep the flow running and serve scheduled executions.

9. Monitoring and Logging

We used Prefect Cloud to monitor the pipeline.

We can view:

* Flow run status
* Task execution status
* Execution logs
* Pipeline history
* Generated artifacts

We also maintain local activity logs and JSON run history.

This helps us track pipeline execution and identify failures.

10. API Integration

For API integration, we used Prefect Cloud’s built-in REST APIs.

We covered eight categories of API operations:

1. Flow information
2. Deployment details
3. Flow runs
4. Run statistics
5. Task runs
6. Logs
7. Artifacts
8. Triggering a new flow run

We accessed these APIs using Python Requests and also prepared a Postman collection.

11. API Testing

We tested the APIs using Python Requests and Postman.

We verified successful and negative scenarios.

Some important HTTP status codes we tested were:

* 200 – Successful request
* 201 – New flow run created
* 401 – Invalid API key
* 404 – Invalid resource ID
* 422 – Invalid request body

Overall, all 19 test checks passed.

12. Conclusion

To conclude, we successfully developed a telecom customer churn analysis workflow.

We performed data preprocessing and exploratory analysis, automated the pipeline using Prefect Cloud, configured scheduled execution, and integrated APIs for accessing pipeline information.

This project demonstrates how data analysis, cloud automation, monitoring, and API integration can work together in a cloud-native solution.

Thank you.
