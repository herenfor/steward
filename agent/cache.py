"""Local prefix diagnostics are message-byte comparisons, never provider cache promises."""
from .packet import digest, encode


def configuration(model, payload=None):
    parameters = {key: value for key, value in (payload or {}).items() if key not in {"messages", "tools"}}
    return digest(encode({"adapter": f"{type(model).__module__}.{type(model).__qualname__}",
                          "endpoint": getattr(model, "url", None), "model": getattr(model, "model", None),
                          "parameters": parameters}))


def _tools(request):
    return request.get("cache_tools_sha256", request["packet"]["tools_sha256"])


def _scope(request):
    state = request["packet"].get("state", {})
    if request.get("dialogue_id"):
        return ("dialogue", request["dialogue_id"])
    return ("execution", state.get("execution_id") or request.get("branch_id") or
            request.get("decision_id") or "session")


def compare(current, previous):
    result = {"request_id": previous["request_id"], "status": "available",
              "shared_messages": 0, "shared_complete_message_bytes": 0, "first_difference": None}
    config = current.get("cache_configuration_sha256")
    if not config or not previous.get("cache_configuration_sha256"):
        return {**result, "status": "unavailable", "reason": "legacy_configuration_unknown"}
    if _tools(current) != _tools(previous):
        return {**result, "reason": "tools_changed"}
    if config != previous["cache_configuration_sha256"]:
        return {**result, "reason": "configuration_changed"}
    old, new = previous["packet"]["parts"], current["packet"]["parts"]
    for left, right in zip(old, new):
        if (left["role"], left["sha256"]) != (right["role"], right["sha256"]):
            result["first_difference"] = {"index": right["index"], "previous_origin": left["origin"],
                                          "current_origin": right["origin"]}
            return {**result, "reason": "message_changed"}
        result["shared_messages"] += 1
        result["shared_complete_message_bytes"] += right["bytes"]
    reason = "identical" if len(old) == len(new) else "append_only" if len(new) > len(old) else "shortened"
    return {**result, "reason": reason}


def prefix_diagnostics(requests):
    """Index observed prefixes in linear input size, including other views and reopened traces."""
    roots, scopes, results = {}, {}, []
    for request in requests:
        previous = scopes.get(_scope(request))
        config = request.get("cache_configuration_sha256")
        best = None
        if config:
            key = (config, _tools(request))
            node = roots.setdefault(key, {"children": {}, "last": None})
            best = node["last"]
            node["last"] = request
            for part in request["packet"]["parts"]:
                child = node["children"].setdefault((part["role"], part["sha256"]),
                                                       {"children": {}, "last": None})
                if child["last"] is not None:
                    best = child["last"]
                child["last"] = request
                node = child
        results.append({"request_id": request["request_id"],
                        "previous_in_execution": compare(request, previous) if previous else None,
                        "best_previous": compare(request, best) if best else None})
        scopes[_scope(request)] = request
    return results


def provider_cache(requests, responses):
    """Only paired provider counters contribute to rates; absent/invalid pairs stay explicit."""
    by_id = {response["request_id"]: response for response in responses}
    rows, invalid, seen = [], 0, set()
    for request in requests:
        scope = _scope(request)
        continuation = scope in seen
        seen.add(scope)
        usage = by_id.get(request["request_id"], {}).get("usage", {})
        total, cached = usage.get("input_tokens"), usage.get("cached_input_tokens")
        if type(total) is int and type(cached) is int:
            if 0 <= cached <= total:
                rows.append({"request_id": request["request_id"], "scope": list(scope),
                             "continuation": continuation, "input_tokens": total,
                             "cached_input_tokens": cached, "uncached_input_tokens": total - cached,
                             "hit_fraction": cached / total if total else None})
            else:
                invalid += 1
    total = sum(row["input_tokens"] for row in rows)
    cached = sum(row["cached_input_tokens"] for row in rows)
    continued = [row for row in rows if row["continuation"]]
    continued_total = sum(row["input_tokens"] for row in continued)
    continued_cached = sum(row["cached_input_tokens"] for row in continued)
    return {"paired_requests": len(rows), "invalid_pairs": invalid,
            "unavailable_requests": len(requests) - len(rows) - invalid,
            "input_tokens": total if rows else None, "cached_input_tokens": cached if rows else None,
            "uncached_input_tokens": total - cached if rows else None,
            "hit_fraction": cached / total if total else None,
            "paired_continuation_requests": len(continued),
            "continuation_hit_fraction": continued_cached / continued_total if continued_total else None,
            "requests": rows}


REGIMES = ("cold_init", "recompose_boot", "probe_enter", "probe_return", "epoch_fold", "steady_step", "legacy_unknown")


def regime_cache(requests, responses):
    """Regime labels are observations; missing historical labels/usage are never invented."""
    diagnostics = {row["request_id"]: row for row in prefix_diagnostics(requests)}
    groups = {name: [] for name in REGIMES}
    for request in requests:
        name = request["packet"].get("state", {}).get("regime")
        groups[name if name in groups else "legacy_unknown"].append(request)
    result = {}
    for regime in REGIMES:
        selected = groups[regime]
        comparisons = [diagnostics[request["request_id"]]["previous_in_execution"] or
                       diagnostics[request["request_id"]]["best_previous"] for request in selected]
        available = [item for item in comparisons if item and item["status"] == "available"]
        appended = sum(item["reason"] == "append_only" for item in available)
        result[regime] = {"requests": len(selected), "local_comparisons": len(available), "append_only": appended,
            "append_only_fraction": appended / len(available) if available else None,
            "provider_cache": provider_cache(selected, responses)}
    return result
