# End-to-End AWS Project: Airline Flight Delay Pipeline
 
An **event-driven, incremental ETL pipeline** on AWS. Daily flight files arrive in **Amazon S3** in Hive-style partitions. An **EventBridge** rule triggers a **Step Functions** state machine, which runs a **Glue Crawler**, waits for it to finish, and then runs a **Glue ETL job**. The job filters delayed flights, enriches them with airport details and loads them into **Amazon Redshift**. **SNS** sends a success or failure notification at the end.
 
> 📄 The step-by-step notes and screenshots are in the Word document in this repository.
 
---
 
## Architecture
 
```mermaid
flowchart LR
    subgraph S3["Amazon S3 (data lake)"]
        D[dim/airports.csv]
        F[daily flights<br/>Hive-style partitions<br/>date=YYYY-MM-DD/]
    end
 
    F -- "Object Created" --> EB[Amazon EventBridge<br/>rule]
    EB --> SF[AWS Step Functions<br/>state machine]
    SF --> CR[Glue Crawler<br/>updates Data Catalog]
    SF --> GJ[Glue ETL job<br/>filter + join + map]
    GJ --> RS[(Amazon Redshift<br/>airlines.daily_flights_fact)]
    D -- "COPY" --> RSD[(Amazon Redshift<br/>airlines.airports_dim)]
    RSD -.-> GJ
    SF --> SNS[Amazon SNS<br/>success / failure]
```
 
| Component | Role |
|---|---|
| **Amazon S3** | Data lake: the airport dimension file plus daily flight files in Hive-style date partitions |
| **Amazon EventBridge** | Detects new objects in the bucket and starts the workflow (the trigger) |
| **AWS Step Functions** | Orchestrates the crawler → wait → Glue job → notification steps (the control flow) |
| **AWS Glue Crawler / Data Catalog** | Discovers the schema of the new partitions and registers the tables |
| **AWS Glue ETL (Studio)** | Filters, joins and maps the data, then loads it into Redshift |
| **Amazon Redshift** | Data warehouse with the airport dimension and flight fact tables |
| **Amazon SNS** | Emails the success or failure of each run |
| **IAM / VPC** | Service roles for Redshift and Glue; Glue connects to Redshift inside its VPC |
 
---
 
## Data Model (Redshift)
 
```sql
CREATE SCHEMA airlines;
 
CREATE TABLE airlines.airports_dim (
    airport_id BIGINT,
    city       VARCHAR(100),
    state      VARCHAR(100),
    name       VARCHAR(200)
);
 
CREATE TABLE airlines.daily_flights_fact (
    carrier     VARCHAR(10),
    dep_airport VARCHAR(200),
    arr_airport VARCHAR(200),
    dep_city    VARCHAR(100),
    arr_city    VARCHAR(100),
    dep_state   VARCHAR(100),
    arr_state   VARCHAR(100),
    dep_delay   BIGINT,
    arr_delay   BIGINT
);
```
 
The airport dimension is loaded once from S3 with `COPY`:
 
```sql
COPY airlines.airports_dim
FROM 's3://<bucket>/dim/airports.csv'
IAM_ROLE 'arn:aws:iam::<account-id>:role/<redshift-s3-access-role>'
DELIMITER ','
IGNOREHEADER 1
REGION 'us-east-2';
```
 
---
 
## Glue ETL Job (Visual)
 
```
daily_flights_data (Data Catalog)
        │
   Filter: depdelay > 60
        │
        ├──── Join ◀── airport_dim (departure airport)
        │
   Change Schema (modify_dept_airport...)
        │
        ├──── Join ◀── airport_dim (arrival airport)
        │
   Change Schema (modify_arr_airport...)
        │
redshift_target_table (Data Catalog → Redshift)
```
 
1. **Source**: read the daily flight data through the Glue Data Catalog table created by the crawler.
2. **Filter**: keep only flights delayed by **more than 60 minutes**.
3. **Join**: enrich them with `airport_dim` to add the **departure** airport's name, city and state, and again for the **arrival** airport.
4. **Change Schema (Apply Mapping)**: drop the columns that are not needed, rename columns (for example `originairportid → dep_airport`) and cast the data types to match the existing Redshift fact table.
5. **Target**: write to Redshift through a Glue **connection**, using an S3 temporary directory for staging and the Redshift IAM role.
6. **Job bookmark: Enable**, so that each run processes only the **new** partitions (incremental load).
 
---
 
## Orchestration (Step Functions)
 
```mermaid
flowchart TD
    S([Start]) --> SC[Glue: StartCrawler]
    SC --> GC[Glue: GetCrawler]
    GC --> C1{Is_Running?<br/>Crawler.State == RUNNING}
    C1 -- yes --> W[Wait] --> GC
    C1 -- no --> JR[Glue: StartJobRun<br/>run and wait]
    JR --> C2{Glue_Job_Status<br/>JobRunState == SUCCEEDED}
    C2 -- yes --> OK[SNS: Success_Notification]
    C2 -- no --> KO[SNS: Failed_Notification]
    JR -. Catch .-> KO
```
 
- **Trigger**: S3 → *Amazon EventBridge: On*. An EventBridge rule on the `Object Created` event starts the state machine whenever a new daily file lands.
- **Polling loop**: the crawler runs asynchronously, so the state machine keeps calling `GetCrawler`, using a **Choice** state (like if/else) and a **Wait** state, until the crawler is no longer `RUNNING`.
- **Error handling**: a `Catch` on the Glue job step sends the run to the failure notification if the job throws an error.
 
---
 
## Setup Overview
 
1. **S3**: create the bucket with the `dim/` folder (airport codes) and the daily flight folders in Hive-style partitions.
2. **Redshift**: create the cluster (or serverless workgroup), the `airlines` schema and both tables, then `COPY` the airport dimension.
3. **IAM**: create a role that lets Redshift read from S3, and a Glue service role with access to S3, Redshift and the Data Catalog.
4. **Glue**:
   - create a Redshift **connection**;
   - create **crawlers** for the S3 flight data and the Redshift tables;
   - build the visual ETL job and **enable the job bookmark**.
5. **SNS**: create a topic and subscribe your email address.
6. **Step Functions**: build the state machine shown above, using the crawler name, job name and SNS topic.
7. **EventBridge**: turn on EventBridge notifications for the bucket and create a rule for `Object Created` events that targets the state machine.
 
---
 
## Key Concepts Demonstrated
- Event-driven architecture (S3 → EventBridge → Step Functions)
- Orchestration with polling loops, Choice states and error catching
- Hive-style partitioning and schema discovery with Glue Crawlers
- Visual Glue ETL: filter, joins and apply mapping
- **Incremental loads with Glue job bookmarks**
- Star-schema loading into Redshift (`COPY` for the dimension, ETL for the fact table)
- Operational alerting with SNS
 
### Azure equivalents
| AWS | Azure |
|---|---|
| EventBridge rule | Storage event trigger |
| Step Functions | ADF pipeline control flow |
| Glue Crawler + Data Catalog | Schema mapping / metadata |
| Glue job "Change Schema" | ADF Copy activity mapping |
| Glue target table | ADF sink |
 
---
 
## Tech Stack
**Amazon S3** · **Amazon EventBridge** · **AWS Step Functions** · **AWS Glue** (Crawler, Data Catalog, Studio ETL, job bookmarks) · **Amazon Redshift** · **Amazon SNS** · **AWS IAM** · **Amazon VPC** · **SQL**

 
