# Task Description

The existing `electric_telemetry` package exports top-process-by-memory metrics via OTEL.
PR #3621 adds binary_mem and average ref count data to those metrics, plus fixes stack_id in OTEL resource for stack telemetry, and adds lux caching on CI.

My job:
1. Rebase the branch onto current main (it's from Dec 2025, likely has conflicts)
2. Review the implementation for correctness - ensure binary_mem is properly included
3. Make sure tests pass
4. Open a clean PR
