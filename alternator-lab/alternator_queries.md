# Alternator queries (boto3)

## Docker

```bash
docker pull scylladb/scylla:latest

docker run --name scylla-alternator -d -p 8000:8000 \
  scylladb/scylla:latest \
  --alternator-port=8000 --alternator-write-isolation=always \
  --smp 1 --memory 1G

docker ps --filter name=scylla-alternator
docker logs scylla-alternator 2>&1 | grep -i alternator
curl http://localhost:8000/

docker exec -it scylla-alternator cqlsh

docker stop scylla-alternator
docker start scylla-alternator
docker rm -f scylla-alternator
```

## Python environment

One-time setup:

```bash
cd ~/Documents/GitHub/scylla-learning-assets/alternator-lab
python3 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip boto3
python -c "import boto3; print(boto3.__version__)"
```

Every new terminal window or tab:

```bash
cd ~/Documents/GitHub/scylla-learning-assets/alternator-lab
source .venv/bin/activate
which python
```

The prompt should start with `(.venv)`, and `which python` should end in `alternator-lab/.venv/bin/python`.

Run scripts:

```bash
python alternator_quickstart.py
python alternator_inserts.py
```

Open the Python prompt for single queries (`>>>`), then `exit()` to leave:

```bash
python
```

Fix `ModuleNotFoundError: No module named 'boto3'` (venv not active):

```bash
source .venv/bin/activate
```

Fix `bad interpreter` after moving the folder (recreate the venv):

```bash
deactivate
rm -rf .venv
python3 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip boto3
```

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

## CQL read queries (cqlsh)

Run `docker exec -it scylla-alternator cqlsh` first. Check the exact keyspace, table and column names with `DESCRIBE` before running the `SELECT`s.

```sql
DESCRIBE KEYSPACES;
DESCRIBE KEYSPACE "alternator_retail";
DESCRIBE TABLE "alternator_retail"."retail";
```

```sql
SELECT "PK", "SK" FROM "alternator_retail"."retail" LIMIT 10;
```

```sql
SELECT * FROM "alternator_retail"."retail" WHERE "PK" = 'CUST#c-2001';
```

```sql
SELECT * FROM "alternator_retail"."retail"
WHERE "PK" = 'CUST#c-2001' AND "SK" = 'PROFILE';
```

```sql
SELECT * FROM "alternator_retail"."retail"
WHERE "PK" = 'CUST#c-2001' AND "SK" >= 'CART#' AND "SK" < 'CART$';
```

```sql
SELECT COUNT(*) FROM "alternator_retail"."retail";
```

```sql
SELECT * FROM system_schema.views WHERE keyspace_name = 'alternator_retail';
```

```sql
SELECT * FROM "alternator_usertable"."usertable";
```

## AWS CLI

```bash
aws dynamodb put-item --endpoint-url http://localhost:8000 \
  --table-name retail \
  --item '{"PK":{"S":"CUST#c-2002"},"SK":{"S":"PROFILE"},"name":{"S":"Ravi"}}'

aws dynamodb get-item --endpoint-url http://localhost:8000 \
  --table-name retail \
  --key '{"PK":{"S":"CUST#c-2002"},"SK":{"S":"PROFILE"}}'

aws dynamodb query --endpoint-url http://localhost:8000 \
  --table-name retail \
  --key-condition-expression "PK = :pk" \
  --expression-attribute-values '{":pk":{"S":"CUST#c-2001"}}'
```