# E-commerce Sales Data Engineering

## Project purpose and current phase

Build a maintainable, production-oriented Databricks pipeline for the supplied customer, product, and order data. Bronze ingestion and Silver validation/quarantine are implemented. PySpark builds Gold master and profit aggregation tables; four SQL queries generate the final reporting outputs.

The repository includes local copies of `Customer.xlsx`, `Products.csv`, and `Orders.json` under `data/` for reference and tests. The operational notebook and job default to `/Volumes/workspace/default/ecommerce_sales/` for their source files. Their observed schemas and data-quality issues are documented in [data-schema.md](./data-schema.md).

## Production direction

- Put reusable Python/PySpark logic in a `src/` package, with notebooks kept thin and orchestration-focused.
- Use `pyproject.toml` and a generated, committed `uv.lock` for reproducible dependencies.
- Keep Databricks job YAML in `resources/jobs/`, packaged Gold SQL in `src/ecommerce_sales/gold/sql/`, layer-specific data contracts in `src/ecommerce_sales/contracts/`, and tests in `tests/`.
- Separate development/test and production deployment targets; keep secrets and production settings out of source control.
- Do not add a machine-learning pipeline until a specific model use case and lifecycle are defined.

See [high-level-design.md](./high-level-design.md) for architecture and proposed repository layout, [data-schema.md](./data-schema.md) for schemas and contracts, and [production-readiness.md](./production-readiness.md) for release and operational requirements.

## Original assignment requirements

You've been assigned to design and implement a data processing system using Databricks for an e-commerce platform. This platform generates a lot of sales data, including details about orders, products, customers, and transactions. Your goal is to use Databricks to create a scalable, efficient, and reliable data engineering solution. This solution should process and analyze the data to provide valuable insights for business stakeholders.

 

Source Datasets:

data folder

 

Data Transformation and Processing:

Your task is to process the raw sales data using Databricks notebooks and PySpark. You need to clean up the data and transform it into structured formats suitable for analysis. Specifically, you should create a master table and perform aggregations based on the requirements provided.

Note: Write appropriate Test Cases (Unit Tests) to ensure the correctness for the given scenarios. Use PySpark (not SQL) for this task.   

Task

Create raw tables for each source dataset
Create an enriched table for customers and products 
Create an enriched table which has
order information 
Profit rounded to 2 decimal places
Customer name and country
Product category and sub category
Create an aggregate table that shows profit by 
Year
Product Category
Product Sub Category
Customer
Using SQL output the following aggregates
Profit by Year
Profit by Year + Product Category
Profit by Customer
Profit by Customer + Year
Notes:

Ensure you understand the task requirements thoroughly before starting.
Pay attention to specific details and expectations outlined in the task descriptions.
Use a test-driven development approach to validate the correctness of your implementations.
Write comprehensive test cases to cover different scenarios and edge cases.
Ensure your solution handles data quality issues and implements robust error-handling mechanisms.
Document your code and assumptions clearly to make it understandable for others.
Consider performance implications and optimize your code for efficiency and scalability.
 
