# Alternator queries (boto3)

## Setup

```python
from decimal import Decimal
import boto3
from boto3.dynamodb.conditions import Key
from botocore.exceptions import ClientError

ddb = boto3.resource("dynamodb", endpoint_url="http://localhost:8000",
                     region_name="us-east-1",
                     aws_access_key_id="dummy", aws_secret_access_key="dummy")
retail = ddb.Table("retail")
```

## Insert one item

```python
retail.put_item(Item={
    "PK": "CUST#c-2001", "SK": "PROFILE",
    "name": "Asha Rao", "email": "asha@example.com", "loyaltyTier": "GOLD"
})
```

## Insert only if new

```python
try:
    retail.put_item(
        Item={"PK": "CUST#c-2001", "SK": "PROFILE", "name": "Asha Rao"},
        ConditionExpression="attribute_not_exists(PK)"
    )
except ClientError as e:
    if e.response["Error"]["Code"] == "ConditionalCheckFailedException":
        print("already exists")
```

## Bulk insert

```python
with retail.batch_writer() as batch:
    for i in range(1, 101):
        price = 10000 + i * 100
        batch.put_item(Item={
            "PK": f"PROD#SKU-{i:04d}", "SK": "META",
            "name": f"Product {i}", "pricePaise": price,
            "GSI1PK": "CAT#shoes", "GSI1SK": f"PRICE#{price:010d}#SKU-{i:04d}"
        })
```

## Upsert and increment

```python
retail.update_item(
    Key={"PK": "CUST#c-2001", "SK": "CART#SKU-0007"},
    UpdateExpression="SET addedAt = :t ADD qty :n",
    ExpressionAttributeValues={":t": "2026-12-22T23:20:00Z", ":n": 1}
)
```

## Nested attributes

```python
retail.put_item(Item={
    "PK": "CUST#c-2001", "SK": "ADDR#home",
    "address": {"line1": "Prestige Tech Park", "city": "Bengaluru", "pin": "560103"},
    "tags": ["default", "home"]
})
```

## Decimal number

```python
retail.put_item(Item={
    "PK": "PROD#SKU-9999", "SK": "META",
    "name": "Gift card", "priceRupees": Decimal("499.50")
})
```

## Get one item

```python
retail.get_item(Key={"PK": "CUST#c-2001", "SK": "PROFILE"})["Item"]
```

## Query a partition

```python
retail.query(KeyConditionExpression=Key("PK").eq("CUST#c-2001"))["Items"]
```

## Query with begins_with

```python
retail.query(
    KeyConditionExpression=Key("PK").eq("CUST#c-2001") & Key("SK").begins_with("CART#")
)["Items"]
```

## Query a GSI

```python
retail.query(
    IndexName="GSI1",
    KeyConditionExpression=Key("GSI1PK").eq("CAT#shoes"),
    Limit=5
)["Items"]
```

