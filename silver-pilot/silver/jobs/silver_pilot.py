"""Local-only Silver pilot. No production catalog, Ozone writes, or inference.

Run using spark-submit with the documented silver_local Iceberg catalog.
"""
import argparse
import json
from decimal import Decimal, InvalidOperation
from pyspark.sql import SparkSession, functions as F, types as T

FIELDS = [
    "source", "marketplace", "category", "item_id", "brand", "sku",
    "product_name", "original_price", "discount_percent", "price",
    "currency", "condition", "stock_quantity", "specifications",
    "description", "rating", "review_count", "is_pre_order",
    "buying_options", "image_url", "product_url", "crawler_at",
]

# These are candidate mappings ONLY: explicitly small and versioned for a pilot.
CATEGORY_MAP_V1 = {
    "laptop": "laptops", "computer_monitors": "monitors",
    "monitor": "monitors", "tablet": "tablets",
}

value_type = T.StructType([
    T.StructField("text_value", T.StringType()),
    T.StructField("number_value", T.DecimalType(24, 6)),
    T.StructField("boolean_value", T.BooleanType()),
    T.StructField("unit", T.StringType()),
    T.StructField("raw_paths", T.ArrayType(T.StringType(), containsNull=False)),
])
spec_type = T.StructType([
    T.StructField("attributes", T.MapType(T.StringType(), T.ArrayType(value_type, False), False)),
    T.StructField("unmapped", T.MapType(T.StringType(), T.StringType(), False)),
])

SCHEMA = T.StructType([
    T.StructField("source", T.StringType(), False),
    T.StructField("marketplace", T.StringType(), False),
    T.StructField("category", T.StringType()),
    T.StructField("item_id", T.StringType()),
    T.StructField("brand", T.StringType()),
    T.StructField("sku", T.StringType()),
    T.StructField("product_name", T.StringType(), False),
    T.StructField("original_price", T.DecimalType(20, 4)),
    T.StructField("discount_percent", T.DecimalType(9, 4)),
    T.StructField("price", T.DecimalType(20, 4)),
    T.StructField("currency", T.StringType()),
    T.StructField("condition", T.StringType()),
    T.StructField("stock_quantity", T.LongType()),
    T.StructField("specifications", spec_type),
    T.StructField("description", T.StringType()),
    T.StructField("rating", T.DecimalType(12, 4)),
    T.StructField("review_count", T.LongType()),
    T.StructField("is_pre_order", T.BooleanType()),
    T.StructField("buying_options", T.ArrayType(T.StringType(), False)),
    T.StructField("image_url", T.StringType()),
    T.StructField("product_url", T.StringType()),
    T.StructField("crawler_at", T.TimestampType(), False),
])


def normalize(raw):
    """Return (product, issues); reject ambiguity rather than guessing."""
    issues = []
    if set(raw) != set(FIELDS):
        raise ValueError("schema_22_mismatch")

    def decimal_value(key, precision, scale):
        value = raw[key]
        if value is None:
            return None
        if isinstance(value, bool) or not isinstance(value, (int, float, str, Decimal)):
            issues.append(key + ":invalid_type")
            return None
        try:
            number = Decimal(str(value))
            if not number.is_finite() or number < 0:
                raise InvalidOperation
            quantum = Decimal(1).scaleb(-scale)
            if number != number.quantize(quantum) or len(number.quantize(quantum).as_tuple().digits) > precision:
                raise InvalidOperation
            return number.quantize(quantum)
        except (InvalidOperation, ValueError):
            issues.append(key + ":invalid_or_ambiguous")
            return None

    def integer_value(key):
        value = raw[key]
        if value is None:
            return None
        if type(value) is int and 0 <= value <= 9223372036854775807:
            return value
        issues.append(key + ":invalid_integer")
        return None

    if not all(isinstance(raw[k], str) and raw[k].strip() for k in ("source", "marketplace", "product_name")):
        raise ValueError("core_fields_missing")
    if raw["item_id"] is None and not raw["product_url"]:
        raise ValueError("identity_missing")
    if not isinstance(raw["crawler_at"], str) or not raw["crawler_at"].endswith(("Z", "+00:00")):
        raise ValueError("timestamp_needs_explicit_UTC")
    from datetime import datetime, timezone
    try:
        stamp = datetime.fromisoformat(raw["crawler_at"].replace("Z", "+00:00")).astimezone(timezone.utc).replace(tzinfo=None)
    except ValueError as exc:
        raise ValueError("invalid_timestamp") from exc

    category = CATEGORY_MAP_V1.get(raw["category"])
    if category is None:
        issues.append("category:requires_mapping_review")

    specs = raw["specifications"]
    if specs is not None and not isinstance(specs, dict):
        issues.append("specifications:unexpected_shape")
        specs = None
    # No technical aliases are approved yet: preserve every raw key/value as JSON.
    envelope = None if specs is None else {
        "attributes": {},
        "unmapped": {"/" + k.replace("~", "~0").replace("/", "~1"):
                     json.dumps(v, ensure_ascii=False, sort_keys=True) for k, v in specs.items()},
    }
    if specs:
        issues.append("specifications:unmapped_pending_review")

    opts = raw["buying_options"]
    if opts is not None and (not isinstance(opts, list) or any(not isinstance(v, str) for v in opts)):
        issues.append("buying_options:unexpected_shape")
        opts = None
    preorder = raw["is_pre_order"]
    if preorder is not None and type(preorder) is not bool:
        issues.append("is_pre_order:invalid_type")
        preorder = None
    product = dict(raw)
    product.update(
        category=category,
        item_id=None if raw["item_id"] is None else str(raw["item_id"]),
        original_price=decimal_value("original_price", 20, 4),
        discount_percent=decimal_value("discount_percent", 9, 4),
        price=decimal_value("price", 20, 4),
        stock_quantity=integer_value("stock_quantity"),
        rating=decimal_value("rating", 12, 4),
        review_count=integer_value("review_count"),
        specifications=envelope, buying_options=opts, is_pre_order=preorder,
        crawler_at=stamp,
    )
    if product["discount_percent"] is not None and product["discount_percent"] > 100:
        issues.append("discount_percent:above_100")
    if product["price"] == 0:
        issues.append("price:zero_semantics_unknown")
    if product["rating"] is not None and product["rating"] > 5:
        issues.append("rating:scale_unverified")
    return tuple(product[k] for k in FIELDS), issues


def run(args):
    spark = SparkSession.builder.appName("Silver-Pilot-Local").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    try:
        # Driver-side streaming proof-of-concept only: intentionally capped small pilot.
        from pathlib import Path
        path = Path(args.input)
        if not path.is_file():
            raise FileNotFoundError(path)
        good, errors = [], []
        with path.open(encoding="utf-8") as stream:
            for i, line in enumerate(stream, start=1):
                if not line.strip():
                    continue
                if i > args.max_lines:
                    raise ValueError("pilot_exceeds_line_cap")
                try:
                    row, issues = normalize(json.loads(line, parse_float=Decimal))
                    good.append(row)
                    errors.extend((i, issue) for issue in issues)
                except (ValueError, TypeError, KeyError) as exc:
                    errors.append((i, "QUARANTINE:" + str(exc)))
        print(json.dumps({"input_lines": len(good) + len({i for i, issue in errors if issue.startswith('QUARANTINE:')}),
                          "products": len(good), "issues": len(errors), "issue_examples": errors[:20]}))
        if not good:
            raise ValueError("no_eligible_products")
        frame = spark.createDataFrame(good, schema=SCHEMA)
        assert frame.columns == FIELDS
        if args.write_iceberg:
            # Explicitly a disposable smoke table, not silver.products.
            spark.sql("CREATE NAMESPACE IF NOT EXISTS silver_local.silver_test")
            frame.createOrReplaceTempView("pilot_rows")
            spark.sql("CREATE TABLE IF NOT EXISTS silver_local.silver_test.products_pilot USING iceberg AS SELECT * FROM pilot_rows WHERE 1=0")
            # This pilot replaces only its own disposable test table contents.
            frame.writeTo("silver_local.silver_test.products_pilot").overwrite(F.lit(True))
            readback = spark.table("silver_local.silver_test.products_pilot")
            assert readback.count() == len(good)
            assert readback.columns == FIELDS
            print("ICEBERG_LOCAL_PILOT_OK", readback.count())
        else:
            print("DRY_RUN_OK", frame.count())
    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True)
    parser.add_argument("--max-lines", type=int, default=500)
    parser.add_argument("--write-iceberg", action="store_true")
    run(parser.parse_args())
