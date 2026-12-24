## This file will contain the steps to configure IAM permissions for the project

We need to allow the local python application to publish the restaurant events into Kinesis using Boto3

## Step 1: Create an IAM policy
    1. Open the IAM console
    2. navigate to Policies -> Create Policy -> JSON
    3. Paste the policy given in iam_policy.json

Replace YOUR_ACCOUNT_ID with your AWS account ID, or copy the stream ARN directly from your Kinesis configuration page.

Click Next and enter:

| Field | Value |
| --- | --- |
| Policy name | `AdityaRestaurantKinesisProducerPolicy` |
| Description | Allows publishing restaurant events to Kinesis |


click CREATE POLICY

## Step 2: Create an IAM user
If you already have a suitable AWS CLI identity, you can reuse it with the above policy. Otherwise, for this local development project:
1. Navigate to IAM → Users → Create user.
2. Enter the username restaurant-event-producer.
3. Leave console access disabled.
4. Select Attach policies directly.
5. Search for RestaurantKinesisProducerPolicy.
6. Select it and create the user.


## Step 3: Configure programmatic access
Prefer temporary credentials through IAM Identity Center if you have it configured. Otherwise, for local development, create an access key:

Navigate to:

IAM → Users → restaurant-event-producer → Security credentials → Create access key

Select Local code as the use case.

Save the access key ID and secret access key securely.

## Step 4: Configure your local machine
Open your VS Code terminal.

Verify that AWS CLI is installed:

``aws --version``


Configure a dedicated profile:
``aws configure --profile restaurant-project``


Enter the requested values:
AWS Access Key ID: <your-access-key>
AWS Secret Access Key: <your-secret-key>
Default region name: us-east-1
Default output format: json


## Step 5: Test the connection
Run:
``aws sts get-caller-identity --profile restaurant-project``


Then verify access to the Kinesis stream:
``aws kinesis describe-stream-summary --stream-name aditya-restaurant-event-stream --region us-east-1 --profile restaurant-project``


The output should contain:

{
    "StreamDescriptionSummary": {
        "StreamName": "aditya-restaurant-event-stream",
        "StreamStatus": "ACTIVE",
        "RetentionPeriodHours": 24,
        "OpenShardCount": 1
    }
}


The actual response will contain additional fields.




