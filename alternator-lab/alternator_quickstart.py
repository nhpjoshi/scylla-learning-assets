"""
Alternator quickstart: talk to a local ScyllaDB with the DynamoDB API using boto3.

Prereqs:
  docker run --name scylla-alternator -d -p 8000:8000 scylladb/scylla:latest \
      --alternator-port=8000 --alternator-write-isolation=always --smp 1 --memory 1G
  python3 -m venv .venv && source .venv/bin/activate && pip install boto3

Run:
  python alternator_quickstart.py
"""

import time
import boto3
from boto3.dynamodb.conditions import Key

ENDPOINT = "http://localhost:8000"

# Auth is off on a default local Alternator, so any region and keys work.
# The only line that differs from AWS DynamoDB code is endpoint_url.
ddb = boto3.resource(
    "dynamodb",
    endpoint_url=ENDPOINT,
    region_name="us-east-1",
    aws_access_key_id="dummy",
    aws_secret_access_key="dummy",
)
client = ddb.meta.client


def create_if_missing(**spec):
    name = spec["TableName"]
    if name in client.list_tables()["TableNames"]:
        print(f"table {name} already exists")
        return ddb.Table(name)
    table = ddb.create_table(**spec)
    table.wait_until_exists()
    print(f"created table {name}")
    return table


# ---------------------------------------------------------------------------
# 1. The example from the ScyllaDB getting-started page
# ---------------------------------------------------------------------------
usertable = create_if_missing(
    TableName="usertable",
    AttributeDefinitions=[{"AttributeName": "key", "AttributeType": "S"}],
    KeySchema=[{"AttributeName": "key", "KeyType": "HASH"}],
    BillingMode="PAY_PER_REQUEST",
)
usertable.put_item(Item={"key": "test", "x": {"hello": "world"}})
print("usertable get:", usertable.get_item(Key={"key": "test"})["Item"])

# ---------------------------------------------------------------------------
# 2. The retail single-table design from the schema guide (PK/SK + GSI2)
# ---------------------------------------------------------------------------
retail = create_if_missing(
    TableName="retail",
    BillingMode="PAY_PER_REQUEST",
    AttributeDefinitions=[
        {"AttributeName": "PK", "AttributeType": "S"},
        {"AttributeName": "SK", "AttributeType": "S"},
        {"AttributeName": "GSI2PK", "AttributeType": "S"},
        {"AttributeName": "GSI2SK", "AttributeType": "S"},
    ],
    KeySchema=[
        {"AttributeName": "PK", "KeyType": "HASH"},
        {"AttributeName": "SK", "KeyType": "RANGE"},
    ],
    GlobalSecondaryIndexes=[
        {
            "IndexName": "GSI2",
            "KeySchema": [
                {"AttributeName": "GSI2PK", "KeyType": "HASH"},
                {"AttributeName": "GSI2SK", "KeyType": "RANGE"},
            ],
            "Projection": {"ProjectionType": "ALL"},
        }
    ],
)

order_id = "o-90812"
ts = "2026-12-22T10:15:04Z"
with retail.batch_writer() as batch:
    batch.put_item(Item={
        "PK": f"ORDER#{order_id}", "SK": "HEADER",
        "customerId": "c-1042", "status": "PLACED",
        "totalPaise": 459900, "currency": "INR",
        "shipTo": {"city": "Bengaluru", "pin": "560103"},
        "GSI2PK": "STATUS#PLACED#2026-12-22#7", "GSI2SK": f"{ts}#{order_id}",
    })
    batch.put_item(Item={"PK": f"ORDER#{order_id}", "SK": "ITEM#1",
                         "sku": "SKU-TSHIRT-M", "qty": 2, "unitPricePaise": 79900})
    batch.put_item(Item={"PK": f"ORDER#{order_id}", "SK": "ITEM#2",
                         "sku": "SKU-SHOES-9", "qty": 1, "unitPricePaise": 300100})

# AP5: order header + lines in one query
resp = retail.query(KeyConditionExpression=Key("PK").eq(f"ORDER#{order_id}"))
print(f"\nAP5 order {order_id}: {len(resp['Items'])} items")
for item in resp["Items"]:
    print("  ", item["SK"], {k: v for k, v in item.items() if k not in ("PK", "SK")})

# AP11: fulfilment queue through the GSI (an index is updated asynchronously,
# so give it a moment on a fresh table)
time.sleep(1)
resp = retail.query(IndexName="GSI2",
                    KeyConditionExpression=Key("GSI2PK").eq("STATUS#PLACED#2026-12-22#7"))
print("\nAP11 GSI2 queue:", [i["PK"] for i in resp["Items"]])

# Single-item conditional write (supported): only ship if still PLACED
retail.update_item(
    Key={"PK": f"ORDER#{order_id}", "SK": "HEADER"},
    UpdateExpression="SET #s = :new",
    ConditionExpression="#s = :old",
    ExpressionAttributeNames={"#s": "status"},
    ExpressionAttributeValues={":new": "SHIPPED", ":old": "PLACED"},
)
print("\nstatus now:",
      retail.get_item(Key={"PK": f"ORDER#{order_id}", "SK": "HEADER"})["Item"]["status"])
