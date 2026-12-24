## This document gives the instructions to setup Amazon Kinesis Streaming Service to simulate orders streaming in real time.

Kinesis will recieve real time events from our Python data producer, which will eventually be consumed by Databricks for processing

## Step1: Create a Kinesis data stream
Go to AWS management console:
1. Select US-East-1 (N.Virginia) as your region
2. Select Kinesis Data Streams (not kinesis data firehose)
3. Click create data stream
4. Enter the following configuration
    1. **Data Stream Name**: aditya-restaurant-event-stream
    2. **Data Stream capacity mode**: provisioned
    3. **Provisioned shards**: 1
    4. **write capacity**: 1 MB/s
    5. **Read Capacity**: 2 MB/s

I'm choosing one provisioned shard because our project is unlikely to generate more than 1,000 records per second. This is sufficient for a development workload.

## Step2: Configure the stream
Once the stream status becomes Active, open its configuration page.

Use the following settings:

| Setting | Recommended value |
| --- | --- |
| Data retention period | 24 hours |
| Shard-level monitoring | Disabled |
| Server-side encryption | Default settings |
| Registered enhanced fan-out consumers | None |
| Shard count | 1 |

We don't need any additional paid features at this stage.

## Step3: Verify stream creation
Your stream should have the following details:

| Property | Value |
| --- | --- |
| Stream name | `project-event-stream` |
| Status | Active |
| Region | `us-east-1` |
| Capacity mode | Provisioned |
| Open shards | 1 |
| Retention period | 24 hours |
| Expected stream ARN format | `arn:aws:kinesis:us-east-1:ACCOUNT_ID:stream/project-event-stream` |

You can also verify it using the AWS CLI:

``aws kinesis describe-stream-summary --stream-name project-event-stream --region us-east-1``


