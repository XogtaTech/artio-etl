# Preventive cost controls

`etl-engine cost-estimate` evaluates a pipeline before Spark starts. It reports
estimated bytes scanned, shuffle volume, runtime, and dollars per configured
target environment.

## Pricing

Pricing is deployment-owned and explicit. Keep a reviewed JSON file in the
repository that runs the gate:

```json
{
  "environments": [
    {
      "name": "emr-prod",
      "executorHourUsd": 0.504,
      "driverHourUsd": 0.126,
      "scanPerTiBUsd": 0,
      "shufflePerTiBUsd": 0
    },
    {
      "name": "databricks-prod",
      "executorHourUsd": 0.78,
      "driverHourUsd": 0.78,
      "scanPerTiBUsd": 0,
      "shufflePerTiBUsd": 0
    }
  ]
}
```

Rates are examples, not a price list. Replace them with the instance, DBU,
reserved-capacity, and regional rates that apply to the target environment.

## Estimate

```sh
etl-engine cost-estimate \
  --file examples/customer_dim_load.pipeline.json \
  --pricing-file pricing.json \
  --history-dir run-manifests \
  --json
```

Source options may include `estimatedBytes` or `estimatedRows`. Explicit byte
hints take precedence, then successful-run manifest history, then documented
row-width assumptions. A report is marked `HIGH`, `MEDIUM`, or `LOW`
confidence. Low-confidence reports should start as advisory until source hints
or measured history are available.

## CI gate

```sh
etl-engine cost-gate \
  --file examples/customer_dim_load.pipeline.json \
  --pricing-file pricing.json \
  --history-dir run-manifests \
  --environment emr-prod \
  --baseline-cost 95 \
  --max-cost-per-run 150 \
  --max-increase-percent 20 \
  --max-increase-usd 25 \
  --json
```

The command exits `0` when policy passes, `1` when the pipeline or cost policy
fails, and `2` when the check itself cannot run. The hard per-run ceiling is
always enforced. When a baseline is supplied, the absolute and percentage
regression limits are also enforced.
