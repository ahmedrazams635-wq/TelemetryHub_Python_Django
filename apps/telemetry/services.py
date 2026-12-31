import logging
from dataclasses import dataclass

from django.db import transaction

from apps.devices.models import Device

from .models import TelemetryReading

logger = logging.getLogger("telemetryhub")


@dataclass
class IngestResult:
    accepted: int
    duplicates: int
    total_submitted: int


def ingest_readings(device: Device, readings: list[dict]) -> IngestResult:
    """Bulk-inserts validated reading dicts for a device, skipping duplicates.

    Duplicates (same device + recorded_at + idempotency_key) are rejected by
    the database's unique constraint via `ignore_conflicts=True`. In that mode
    Django does not report which rows were inserted (no primary keys are set),
    so the inserted count is the change in matching rows. The device row is
    locked first, so concurrent submissions for the same device cannot skew
    each other's counts.
    """
    if not readings:
        return IngestResult(accepted=0, duplicates=0, total_submitted=0)

    objects = [
        TelemetryReading(
            device=device,
            metric_type=r["metric_type"],
            custom_metric_name=r.get("custom_metric_name", ""),
            value=r["value"],
            unit=r.get("unit", ""),
            recorded_at=r["recorded_at"],
            idempotency_key=r["idempotency_key"],
            raw_payload=r.get("raw_payload") or {},
        )
        for r in readings
    ]

    # Every row this call could insert matches this filter. The time bounds
    # keep the counts on the (device, recorded_at) index.
    timestamps = [r["recorded_at"] for r in readings]
    matching = TelemetryReading.objects.filter(
        device=device,
        recorded_at__range=(min(timestamps), max(timestamps)),
        idempotency_key__in=[r["idempotency_key"] for r in readings],
    )

    with transaction.atomic():
        Device.objects.select_for_update(no_key=True).get(pk=device.pk)
        before = matching.count()
        TelemetryReading.objects.bulk_create(objects, ignore_conflicts=True, batch_size=500)
        inserted = matching.count() - before
        device.touch_last_seen()

    duplicates = max(0, len(readings) - inserted)

    logger.info(
        "telemetry_ingested",
        extra={
            "device_id": device.id,
            "submitted": len(readings),
            "accepted": inserted,
            "duplicates": duplicates,
        },
    )
    return IngestResult(accepted=inserted, duplicates=duplicates, total_submitted=len(readings))
