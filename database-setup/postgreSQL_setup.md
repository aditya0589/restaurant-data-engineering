
## This document gives the instructions to set up a PostgreSQL database using Neon.

PostgreSQL will serve as the operational database for our Restaurant Data Engineering project. It will store restaurant details, customer information, menu items, historical orders and customer reviews, which will eventually be consumed by Databricks for processing.

Initially, Amazon Aurora PostgreSQL was considered for this implementation. However, due to authentication challenges, infrastructure costs and Databricks Free Edition limitations, we decided to use Neon PostgreSQL instead.

## Step1: Create a Neon PostgreSQL database

Go to the Neon management console (https://neon.com):

1. Create a new account or sign in to an existing account.
2. Create a new project or select an existing project.
3. Select the following configuration:

    | Setting | Recommended value |
    | --- | --- |
    | Cloud provider | AWS |
    | Region | US-East-1 (N. Virginia) |
    | Pricing plan | Free |
    | Database branch | main |
    | Database name | restaurant_db |
    | Database owner | neondb_owner |

4. Navigate to the Databases section.
5. Click Create Database.
6. Enter `restaurant_db` as the database name.
7. Select `neondb_owner` as the database owner.
8. Confirm database creation.

We are choosing Neon Free Edition because it provides a managed PostgreSQL database without requiring us to provision and maintain dedicated database infrastructure.

The AWS US-East-1 region is selected to maintain consistency with the other AWS services used in this project.

## Step2: Connect to the PostgreSQL database

We will use AWS CloudShell to interact with the PostgreSQL database and import our source datasets.

Go to the Neon management console:

1. Open the newly created database project.
2. Click Connect.
3. Select the following connection settings:

    | Setting | Value |
    | --- | --- |
    | Branch | main |
    | Database | restaurant_db |
    | Role | neondb_owner |
    | Connection pooling | Disabled |
    | Connection format | psql |
    | SSL mode | require |

4. Copy the generated PostgreSQL connection command.
5. Open the AWS Management Console.
6. Select US-East-1 (N. Virginia) as your region.
7. Launch AWS CloudShell.
8. Execute the connection command copied from Neon.

Once the connection is established, verify that you are connected to the `restaurant_db` database.

We are using the direct PostgreSQL endpoint instead of the pooled endpoint to simplify database administration and integration with external services.

Do not expose the connection string or database password in the GitHub repository.

## Step3: Prepare the source datasets

The source datasets are stored as CSV files in Amazon S3.

Download the required CSV files from the S3 bucket into the AWS CloudShell home directory.

The following files are required:

| File name | Description |
| --- | --- |
| restaurants.csv | Restaurant master data |
| customers.csv | Customer master data |
| menu_items.csv | Restaurant menu items and pricing |
| historical_orders.csv | Historical order transactions |
| customer_reviews.csv | Customer reviews and ratings |

Verify that all five CSV files are available in CloudShell before proceeding.

Our S3 bucket is named `aditya-kinesis-test-bucket`.

## Step4: Create the PostgreSQL tables

Connect to the PostgreSQL database using the `neondb_owner` account.

Execute the table creation statements provided in the accompanying PostgreSQL SQL script.

The following tables will be created inside the `public` schema:

| Table name | Primary key | Description |
| --- | --- | --- |
| restaurants | restaurant_id | Stores restaurant information |
| customers | customer_id | Stores customer information |
| menu_items | restaurant_id, item_id | Stores restaurant-specific menu items |
| historical_orders | order_id | Stores historical order transactions |
| reviews | review_id | Stores customer feedback and ratings |

The `menu_items` table uses a composite primary key because menu items are identified within their respective restaurants.

The historical orders table stores order item information in a serialized text format, which will eventually be parsed during data transformation in Databricks.

Foreign key constraints have not been implemented at this stage. Referential integrity checks will also be performed during downstream data processing.

## Step5: Import the historical data

Once all five tables have been created, populate them using the CSV files downloaded from Amazon S3.

We will use the PostgreSQL `\copy` command to import the CSV files from AWS CloudShell into the remote Neon PostgreSQL database.

Execute the import commands provided in the accompanying PostgreSQL SQL script.

Import the datasets in the following order:

1. restaurants.csv
2. customers.csv
3. menu_items.csv
4. historical_orders.csv
5. customer_reviews.csv

The following table mappings should be maintained:

| Source file | Destination table |
| --- | --- |
| restaurants.csv | public.restaurants |
| customers.csv | public.customers |
| menu_items.csv | public.menu_items |
| historical_orders.csv | public.historical_orders |
| customer_reviews.csv | public.reviews |

We are using `\copy` instead of the server-side `COPY` command because the CSV files are stored in AWS CloudShell rather than on the PostgreSQL database server.

Ensure that the CSV column ordering matches the destination table column ordering.

## Step6: Create a dedicated database user for Databricks

Instead of using the database owner credentials for external integrations, we will create a separate read-only PostgreSQL user.

Connect to the database using the `neondb_owner` account and execute the role creation statements provided in the accompanying SQL script.

Use the following configuration:

| Setting | Value |
| --- | --- |
| Username | databricks_user |
| Password | Strong user-defined password |
| Login access | Enabled |
| Database | restaurant_db |
| Schema | public |
| Superuser privileges | Disabled |
| Replication privileges | Not required |

Neon may reject passwords that do not meet its password security requirements. Ensure that a strong password is used.

We are creating a dedicated user to follow the principle of least privilege. Databricks only requires read access to the operational database and does not need database administration privileges.

## Step7: Configure database permissions

Grant the following permissions to `databricks_user` using the statements provided in the accompanying SQL script:

| Permission | Purpose |
| --- | --- |
| CONNECT | Allows connection to restaurant_db |
| USAGE | Allows access to the public schema |
| SELECT | Allows reading existing tables |
| Default SELECT privileges | Allows reading future tables created by the configured database owner |

The Databricks user does not require INSERT, UPDATE, DELETE or DROP permissions.

Default privileges are configured so that future tables created by the database owner can also be accessed by the ingestion user.

Once the permissions have been configured:

1. Disconnect from the database owner account.
2. Establish a new connection using `databricks_user`.
3. Verify that the user can connect to `restaurant_db`.
4. Verify that the user can query all five tables.

## Step8: Prepare the database for query-based Change Data Capture

Since we are using query-based incremental ingestion instead of PostgreSQL WAL-based CDC, we need a cursor column that identifies newly inserted and modified records.

Connect to PostgreSQL using the `neondb_owner` account.

Execute the cursor column creation statements provided in the accompanying SQL script.

Add the following column to all five tables:

| Property | Value |
| --- | --- |
| Column name | updated_at |
| Data type | TIMESTAMPTZ |
| Default value | NOW() |
| Nullable | No |
| Purpose | Incremental ingestion cursor |

The cursor column must be available in the following tables:

1. public.restaurants
2. public.customers
3. public.menu_items
4. public.historical_orders
5. public.reviews

Whenever a new record is inserted into PostgreSQL, the `updated_at` column automatically receives a timestamp through its default value.

Whenever an existing record is modified, the `updated_at` column must also be explicitly updated to the current timestamp.

This allows downstream ingestion services to identify records that have changed since the previous ingestion run.

### Change Data Capture capabilities

| Database operation | Current implementation |
| --- | --- |
| INSERT | Timestamp populated automatically |
| UPDATE | Timestamp refreshed manually |
| DELETE | Not captured by the cursor alone |
| Intermediate changes | Not guaranteed to be captured |
| Logical replication | Not required |

We will not configure PostgreSQL triggers at this stage. The cursor column will be maintained manually during development.

Automatic timestamp maintenance and delete tracking can be implemented once the complete data engineering pipeline has been developed and validated.

## Step9: Verify the database setup

Execute the data validation queries provided in the accompanying PostgreSQL SQL script.

The database should contain the following number of records:

| Table name | Expected record count |
| --- | ---: |
| restaurants | 5 |
| customers | 500 |
| menu_items | 145 |
| historical_orders | 8,000 |
| reviews | 78 |
| **Total** | **8,728** |

Additionally, verify the following:

1. All five tables exist inside the public schema.
2. All tables have their respective primary keys.
3. All five tables contain the updated_at cursor column.
4. The updated_at column does not contain NULL values.
5. The databricks_user account can query all five tables.
6. The database is accessible using the direct PostgreSQL endpoint.

## Step10: Verify the final database configuration

The PostgreSQL database should have the following configuration:

| Property | Value |
| --- | --- |
| Database provider | Neon |
| Database engine | PostgreSQL |
| Cloud provider | AWS |
| Region | us-east-1 |
| Pricing plan | Free |
| Database name | restaurant_db |
| Branch | main |
| Schema | public |
| Database owner | neondb_owner |
| Ingestion user | databricks_user |
| Connection port | 5432 |
| Connection pooling | Disabled |
| SSL encryption | Enabled |
| Total tables | 5 |
| Total historical records | 8,728 |
| Incremental cursor | updated_at |
| Logical replication | Not required |
| Automatic triggers | Not configured |

The PostgreSQL database is now ready to serve as the operational data source for our Restaurant Data Engineering project.

All executable PostgreSQL statements are maintained separately in the accompanying SQL script.

N7@vK9#rT4!mX2$pL8&Q