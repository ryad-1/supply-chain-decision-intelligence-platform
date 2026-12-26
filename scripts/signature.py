"""Stable business signatures for the local Olist demonstration, excluding audit dates."""
from verify import ROOT, sql
import json

tables = list(json.loads((ROOT / "config/serving/gold_tables.json").read_text()).values())
tables.extend(["monitoring.event_flow", "monitoring.quality"])
for name in sorted(tables):
    if not all(part.isidentifier() for part in name.split(".")):
        raise ValueError(name)
    print(name, sql(f"""
        WITH business AS (
          SELECT (to_jsonb(t) - ARRAY['_published_at','published_at','_generated_at',
            '_detected_at','_batch_id','_scoring_timestamp','_gold_timestamp',
            '_forecast_timestamp','_prediction_timestamp'])::text AS value
          FROM {name} AS t
        )
        SELECT count(*), encode(sha256(convert_to(coalesce(
          string_agg(value,E'\\n' ORDER BY value),''),'UTF8')),'hex') FROM business
    """))
