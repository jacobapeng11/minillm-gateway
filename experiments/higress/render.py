import json
from pathlib import Path


def addr(p):
    return {"socket_address": {"address": "127.0.0.1", "port_value": p}}


def cluster(name, ports):
    return dict(
        name=name,
        type="STATIC",
        connect_timeout="3s",
        lb_policy="ROUND_ROBIN",
        load_assignment=dict(
            cluster_name=name,
            endpoints=[
                dict(lb_endpoints=[dict(endpoint=dict(address=addr(p))) for p in ports])
            ],
        ),
    )


def cfg(i):
    key = ["", "ai-load-balancer", "ai-endpoint-picker", "hetero"][i]
    name = "outbound|18360||engines.static"
    cl = cluster(name, [18361, 18362, 18363])
    cl["health_checks"] = [
        dict(
            timeout="2s",
            interval="1s",
            unhealthy_threshold=2,
            healthy_threshold=1,
            http_health_check=dict(path="/metrics"),
            store_metrics=True,
        )
    ]
    clusters = [cl]
    opt = {}
    if i == 1:
        clusters.append(cluster("outbound|18367||bench-redis.static", [18367]))
        opt = dict(
            lb_type="endpoint",
            lb_policy="prefix_cache",
            lb_config=dict(
                serviceFQDN="bench-redis.static",
                servicePort=18367,
                redisKeyTTL=900,
                timeout=3000,
            ),
        )
    if i == 3:
        opt = json.loads(Path("hetero.example.json").read_text())
    plugin = dict(
        name=key,
        root_id=key,
        vm_config=dict(
            vm_id=key,
            runtime="envoy.wasm.runtime.v8",
            code=dict(local=dict(filename="/hg/" + key + ".wasm")),
        ),
        configuration={
            "@type": "type.googleapis.com/google.protobuf.StringValue",
            "value": json.dumps(opt, separators=(",", ":")),
        },
    )
    filters = [
        dict(
            name="envoy.filters.http.wasm",
            typed_config={
                "@type": "type.googleapis.com/envoy.extensions.filters.http.wasm.v3.Wasm",
                "config": plugin,
            },
        ),
        dict(
            name="envoy.filters.http.router",
            typed_config={
                "@type": "type.googleapis.com/envoy.extensions.filters.http.router.v3.Router"
            },
        ),
    ]
    route = dict(
        name="tool_replay",
        match=dict(path="/v1/chat/completions"),
        route=dict(cluster=name, timeout="310s"),
    )
    hcm = {
        "@type": "type.googleapis.com/envoy.extensions.filters.network.http_connection_manager.v3.HttpConnectionManager",
        "stat_prefix": "hg",
        "generate_request_id": False,
        "stream_idle_timeout": "300s",
        "route_config": dict(
            name="bench",
            virtual_hosts=[dict(name="bench", domains=["*"], routes=[route])],
        ),
        "http_filters": filters,
        "access_log": [
            dict(
                name="envoy.access_loggers.stdout",
                typed_config={
                    "@type": "type.googleapis.com/envoy.extensions.access_loggers.stream.v3.StdoutAccessLog",
                    "log_format": dict(
                        text_format_source=dict(
                            inline_string="HG %REQ(X-LAB-ID)% %UPSTREAM_HOST% %RESPONSE_CODE% %RESPONSE_FLAGS% %DURATION%\n"
                        )
                    ),
                },
            )
        ],
    }
    listener = dict(
        name=key,
        address=addr(18340 + i),
        per_connection_buffer_limit_bytes=8388608,
        filter_chains=[
            dict(
                filters=[
                    dict(
                        name="envoy.filters.network.http_connection_manager",
                        typed_config=hcm,
                    )
                ]
            )
        ],
    )
    return dict(
        admin=dict(address=addr(18350 + i)),
        static_resources=dict(listeners=[listener], clusters=clusters),
    )


if __name__ == "__main__":
    out = Path("generated")
    out.mkdir(exist_ok=True)
    for i in (1, 2, 3):
        (out / f"hg{i}.json").write_text(json.dumps(cfg(i), indent=2), encoding="utf8")
