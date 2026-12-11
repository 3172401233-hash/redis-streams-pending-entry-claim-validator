"""Deliberately unsafe identity-only Redis Streams negative control.

This model omits delivery generations, consumer incarnations, stream epochs and
tenant-scoped identity.  It replays the reported interleaving and is expected
to accept stale acks, execute a reused business key twice, acknowledge trimmed
PEL entries and collide reused IDs across tenants.
"""

from __future__ import annotations

from typing import Any


class LegacyEngine:
    def __init__(self) -> None:
        self.streams: dict[str, dict[str, dict[str, str]]] = {}
        self.groups: dict[tuple[str, str], dict[str, Any]] = {}
        self.pel: dict[tuple[str, str, str], dict[str, Any]] = {}
        self.business_effects: list[dict[str, Any]] = []
        self.events: list[dict[str, Any]] = []
        self.ack_log: list[dict[str, Any]] = []
        self.violations: list[dict[str, Any]] = []

    def _event(self, at_ms: int, kind: str, message: str, **details: Any) -> None:
        self.events.append({"at_ms": at_ms, "kind": kind, "message": message, **details})

    def xadd(self, stream: str, entry_id: str, fields: dict[str, str], at_ms: int) -> None:
        self.streams.setdefault(stream, {})[entry_id] = dict(fields)
        self._event(at_ms, "xadd", f"XADD {stream} {entry_id}", entry_id=entry_id)

    def xgroup_create(self, stream: str, group: str, at_ms: int) -> None:
        self.groups[(stream, group)] = {"last_delivered_id": "0-0"}
        self._event(at_ms, "xgroup_create", f"XGROUP CREATE {stream} {group}")

    def xreadgroup(
        self,
        stream: str,
        group: str,
        consumer: str,
        at_ms: int,
        *,
        count: int = 10,
        tenant_id: str = "tenant-a-82549",
    ) -> list[dict[str, Any]]:
        group_state = self.groups[(stream, group)]
        messages = []
        for entry_id, fields in list(self.streams.get(stream, {}).items())[:count]:
            pending = {
                "tenant_id": tenant_id,
                "stream": stream,
                "group": group,
                "entry_id": entry_id,
                "fields": dict(fields),
                "consumer_name": consumer,
                "delivery_count": 1,
            }
            self.pel[(stream, group, entry_id)] = pending
            messages.append(dict(pending))
            group_state["last_delivered_id"] = entry_id
        self._event(
            at_ms,
            "xreadgroup",
            f"XREADGROUP {group} {consumer}",
            entries=[item["entry_id"] for item in messages],
        )
        return messages

    def xclaim(
        self,
        stream: str,
        group: str,
        entry_id: str,
        consumer: str,
        at_ms: int,
        *,
        tenant_id: str = "tenant-a-82549",
    ) -> dict[str, Any]:
        key = (stream, group, entry_id)
        pending = self.pel[key]
        old_consumer = pending["consumer_name"]
        pending["consumer_name"] = consumer
        pending["delivery_count"] += 1
        pending["tenant_id"] = tenant_id
        self._event(
            at_ms,
            "xclaim",
            f"XCLAIM {entry_id} -> {consumer}",
            old_consumer=old_consumer,
            delivery_count=pending["delivery_count"],
        )
        return dict(pending)

    def xack(
        self,
        stream: str,
        group: str,
        entry_id: str,
        at_ms: int,
        *,
        consumer: str = "worker-orders",
        tenant_id: str = "tenant-a-82549",
    ) -> dict[str, Any]:
        key = (stream, group, entry_id)
        pending = self.pel.get(key)
        if pending is None:
            result = {"acked": False, "reason": "pel_missing", "consumer": consumer}
            self.ack_log.append({"at_ms": at_ms, "entry_id": entry_id, **result})
            self._event(at_ms, "xack_missing", f"XACK missing PEL {entry_id}")
            return result
        stale_owner = pending["consumer_name"] != consumer
        cross_tenant = pending["tenant_id"] != tenant_id
        trimmed = entry_id not in self.streams.get(stream, {})
        self.pel.pop(key)
        result = {
            "acked": True,
            "entry_id": entry_id,
            "caller_consumer": consumer,
            "pel_owner": pending["consumer_name"],
            "caller_tenant": tenant_id,
            "pel_tenant": pending["tenant_id"],
            "stale_owner": stale_owner,
            "cross_tenant": cross_tenant,
            "trimmed_stream_entry": trimmed,
        }
        self.ack_log.append({"at_ms": at_ms, **result})
        if stale_owner:
            self.violations.append(
                {"code": "stale_ack_accepted", "entry_id": entry_id, **result}
            )
        if trimmed:
            self.violations.append(
                {"code": "trimmed_pending_ack", "entry_id": entry_id, **result}
            )
        if cross_tenant:
            self.violations.append(
                {"code": "cross_tenant_identity_misack", "entry_id": entry_id, **result}
            )
        self._event(at_ms, "xack", f"XACK accepted {entry_id}", **result)
        return result

    def xtrim(self, stream: str, min_id: str, at_ms: int) -> list[str]:
        removed = [
            entry_id
            for entry_id in list(self.streams.get(stream, {}))
            if entry_id < min_id
        ]
        for entry_id in removed:
            self.streams[stream].pop(entry_id, None)
        self._event(at_ms, "xtrim", f"XTRIM {stream} MINID {min_id}", removed=removed)
        return removed

    def failover_recover(
        self,
        stream: str,
        group: str,
        recovered_pel: list[dict[str, Any]],
        at_ms: int,
    ) -> int:
        imported = 0
        for raw in recovered_pel:
            key = (stream, group, raw["entry_id"])
            self.pel[key] = {
                "tenant_id": raw.get("tenant_id", "tenant-a-82549"),
                "stream": stream,
                "group": group,
                "entry_id": raw["entry_id"],
                "fields": dict(raw.get("fields", {})),
                "consumer_name": raw.get("consumer_name", "worker-orders"),
                "delivery_count": int(raw.get("delivery_count", 1)),
            }
            imported += 1
        self._event(
            at_ms,
            "failover_recover",
            f"Recovered {imported} raw PEL records without generation fence",
            imported=imported,
        )
        return imported

    def execute(self, worker: str, pending: dict[str, Any], request_id: str, at_ms: int) -> None:
        effect = {
            "worker": worker,
            "request_id": request_id,
            "tenant_id": pending.get("tenant_id"),
            "entry_id": pending["entry_id"],
            "business_key": pending["fields"].get("business_key", pending["entry_id"]),
            "at_ms": at_ms,
        }
        self.business_effects.append(effect)
        self._event(
            at_ms,
            "business_execute",
            f"{worker} executed {effect['business_key']}",
            worker=worker,
            request_id=request_id,
            tenant_id=pending.get("tenant_id"),
            entry_id=pending["entry_id"],
            business_key=effect["business_key"],
        )


class LegacyStreamsCampaign:
    """Run the unsafe interleaving and summarize reproduced pathology."""

    def run(self) -> dict[str, Any]:
        engine = LegacyEngine()
        tenant_a = "tenant-a-82549"
        tenant_b = "tenant-b-reuse-82549"
        stream = "orders-events"
        group = "orders-workers"
        trimmed_id = "1765400000500-0"
        e1 = "1765400001000-0"
        e2 = "1765400001100-0"

        engine.xadd(
            stream,
            trimmed_id,
            {"tenant_id": tenant_a, "business_key": "order-trimmed-82549"},
            100,
        )
        engine.xadd(
            stream, e1, {"tenant_id": tenant_a, "business_key": "order-1001-82549"}, 110
        )
        engine.xadd(
            stream, e2, {"tenant_id": tenant_a, "business_key": "order-1002-82549"}, 120
        )
        engine.xgroup_create(stream, group, 130)
        engine.xreadgroup(stream, group, "worker-orders", 140, count=3, tenant_id=tenant_a)

        claimed_e1 = engine.xclaim(stream, group, e1, "worker-e1-new", 300, tenant_id=tenant_a)
        engine.execute("worker-e1-new", claimed_e1, "legacy-e1-request", 320)
        engine.xack(
            stream, group, e1, 500, consumer="worker-orders", tenant_id=tenant_a
        )
        engine.xack(
            stream, group, e1, 520, consumer="worker-e1-new", tenant_id=tenant_a
        )

        claimed_a = engine.xclaim(stream, group, e2, "worker-claim-a", 350, tenant_id=tenant_a)
        engine.execute("worker-claim-a", claimed_a, "legacy-e2-a", 360)
        claimed_b = engine.xclaim(stream, group, e2, "worker-claim-b", 400, tenant_id=tenant_a)
        engine.execute("worker-claim-b", claimed_b, "legacy-e2-b", 410)
        engine.xack(stream, group, e2, 420, consumer="worker-claim-a", tenant_id=tenant_a)
        engine.xack(stream, group, e2, 430, consumer="worker-claim-b", tenant_id=tenant_a)

        engine.xtrim(stream, e1, 580)
        engine.failover_recover(
            stream,
            group,
            [
                {
                    "entry_id": trimmed_id,
                    "consumer_name": "worker-orders",
                    "delivery_count": 1,
                    "tenant_id": tenant_a,
                    "fields": {"tenant_id": tenant_a, "business_key": "order-trimmed-82549"},
                }
            ],
            600,
        )
        recovered_trim = engine.pel[(stream, group, trimmed_id)]
        engine.execute("worker-orders-recovered", recovered_trim, "legacy-trim-request", 680)
        engine.xack(
            stream,
            group,
            trimmed_id,
            700,
            consumer="worker-orders",
            tenant_id=tenant_a,
        )

        engine.xadd(
            stream,
            trimmed_id,
            {"tenant_id": tenant_b, "business_key": "order-reuse-b-82549"},
            900,
        )
        engine.failover_recover(
            stream,
            group,
            [
                {
                    "entry_id": trimmed_id,
                    "consumer_name": "worker-orders",
                    "delivery_count": 1,
                    "tenant_id": tenant_b,
                    "fields": {"tenant_id": tenant_b, "business_key": "order-reuse-b-82549"},
                }
            ],
            910,
        )
        reused_b_pending = engine.pel[(stream, group, trimmed_id)]
        engine.execute(
            "worker-orders-tenant-b",
            reused_b_pending,
            "legacy-tenant-b-reuse-request",
            940,
        )
        engine.xack(
            stream,
            group,
            trimmed_id,
            950,
            consumer="worker-orders",
            tenant_id=tenant_a,
        )

        by_business: dict[str, list[dict[str, Any]]] = {}
        for effect in engine.business_effects:
            by_business.setdefault(effect["business_key"], []).append(effect)
        duplicated_keys = {
            key: effects for key, effects in by_business.items() if len(effects) > 1
        }
        violation_codes = sorted({item["code"] for item in engine.violations})
        report = {
            "engine": "legacy-identity-only",
            "reproduces_incident": bool(violation_codes and duplicated_keys),
            "violation_count": len(engine.violations),
            "violation_codes": violation_codes,
            "violations": engine.violations,
            "business_effect_count": len(engine.business_effects),
            "duplicate_business_keys": {
                key: {"occurrences": len(effects), "requests": [item["request_id"] for item in effects]}
                for key, effects in duplicated_keys.items()
            },
            "stale_ack_accepted_count": sum(
                item["code"] == "stale_ack_accepted" for item in engine.violations
            ),
            "trimmed_pending_ack_count": sum(
                item["code"] == "trimmed_pending_ack" for item in engine.violations
            ),
            "cross_tenant_misack_count": sum(
                item["code"] == "cross_tenant_identity_misack" for item in engine.violations
            ),
            "events": engine.events,
            "business_effects": engine.business_effects,
        }
        return report
