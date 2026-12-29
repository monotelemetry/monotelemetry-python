import asyncio

import httpx

import monotelemetry as mtel
from monotelemetry.http import ASGI, httpx_hooks

PARENT = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00"


def test_trace_pair_is_scoped_to_the_request_and_output():
    plain = []
    enriched = []
    first = mtel.Emitter("comments", sink=plain.append)
    second = mtel.Emitter("comments", sink=mtel.TraceIdSink(enriched.append))

    async def app(scope, receive, send):
        await asyncio.sleep(0)
        post = mtel.context()["post_id"]
        with mtel.scope(comment_id="C7"):
            first.event(post)
            second.event(post)
            request = httpx.Request("POST", "http://internal/next")
            hook = httpx_hooks()["request"][0]
            hook(request)
            assert request.headers["traceparent"] == PARENT.replace("4bf9", post)
            assert request.headers["tracestate"] == "vendor=" + post
            assert request.headers["baggage"] == f"comment_id=C7,post_id={post};origin=edge;flag"
            request.url = httpx.URL("https://external/")
            hook(request)
            assert not {"baggage", "traceparent", "tracestate"}.intersection(request.headers)

    async def run(post):
        headers = [
            (b"traceparent", PARENT.replace("4bf9", post).encode()),
            (b"tracestate", f"vendor={post}".encode()),
            (
                b"baggage",
                f"post_id={post};origin=edge;flag".encode(),
            ),
        ]
        await ASGI(app)({"type": "http", "headers": headers}, None, None)
        assert mtel.Propagation().inject_headers() == {}

    async def main():
        await asyncio.gather(run("1234"), run("6789"))

    asyncio.run(main())
    assert len(plain) == len(enriched) == 2
    for raw, record in zip(plain, enriched, strict=True):
        post = record["name"]
        assert raw["context"] == {"post_id": post, "comment_id": "C7"}
        assert record["context"] == {
            **raw["context"],
            "trace_id": PARENT.replace("4bf9", post)[3:35],
        }


def test_trace_fields_in_baggage_are_independent():
    p = mtel.Propagation()
    headers = {
        "baggage": "spanId=app,trace_id=custom;flag,traceparent=local,tracestate=opaque",
        "traceparent": PARENT,
        "tracestate": "vendor=one",
    }
    events = []
    emitter = mtel.Emitter("comments", sink=mtel.TraceIdSink(events.append))
    with p.receive(headers):
        emitter.event("comment.posted")
        assert p.inject_headers() == headers
        assert events[0]["context"]["trace_id"] == "custom"


def test_invalid_and_existing_headers():
    p = mtel.Propagation()
    for header in [PARENT + "-extra", PARENT.replace(PARENT[3:35], "0" * 32), ""]:
        with p.receive([("traceparent", header), ("tracestate", "v=1")]):
            assert p.inject_headers() == {}
    with p.receive([("traceparent", PARENT), ("tracestate", "v=1,v=2")]):
        assert p.inject_headers() == {"traceparent": PARENT}
        assert p.inject_headers([("Traceparent", "existing")]) == {}


def test_future_trace_version_and_vendor_state():
    p = mtel.Propagation()
    future = "01-" + PARENT[3:] + "-extension"
    state = "a=one, ,1@vendor=two"
    with p.receive([("traceparent", future), ("tracestate", state)]):
        assert p.inject_headers() == {"traceparent": future, "tracestate": state}
    for invalid in ["a =one", "a=one,a=two", "a=one\n"]:
        with p.receive([("traceparent", future), ("tracestate", invalid)]):
            assert p.inject_headers() == {"traceparent": future}


def test_injection_requires_room_for_all_missing_members():
    p = mtel.Propagation()
    members = [f"k{i}=x" for i in range(63)]
    with p.receive({"traceparent": PARENT}), mtel.scope(a="1", b="="):
        existing = [("baggage", ",".join(members[:-1])), ("baggage", members[-1])]
        assert p.inject_headers(existing) == {"traceparent": PARENT}
        members[0] = "a=;origin=edge"
        full = p.inject_headers({"baggage": ",".join(members)})
        assert full["baggage"] == ",".join(members) + ",b=%3D"
        assert p.inject_headers(full) == {}

        suffix = ",a=1,b=%3D"
        prefix = "x=" + "z" * (8192 - 2 - len(suffix))
        assert p.inject_headers({"baggage": prefix})["baggage"] == prefix + suffix
        assert p.inject_headers({"baggage": prefix + "z"}) == {"traceparent": PARENT}
        with mtel.scope(c="x" * 8193):
            assert p.inject_headers() == {"traceparent": PARENT}


def test_combined_header_limits_and_bad_encoding():
    p = mtel.Propagation()
    full = ",".join(f"k{i}=ok" for i in range(64))
    with p.receive({"Baggage": full}):
        assert len(mtel.context()) == 64
    with p.receive([("baggage", full), ("baggage", "more=1")]):
        assert not mtel.context()
    wide = "b=" + "中" * 3000
    with p.receive([("baggage", "a=1"), ("baggage", wide)]):
        assert not mtel.context()
    with mtel.scope(user="U7"):
        assert p.inject_headers({"baggage": wide}) == {}
    with p.receive({"baggage": "valid=1,bad=%ZZ,utf=%FF"}):
        assert mtel.context() == {"valid": "1", "utf": "\ufffd"}
    state = "," + ",".join(f"k{i}={'x' * 20}" for i in range(32))
    with p.receive([("traceparent", PARENT), ("tracestate", state)]):
        assert p.inject_headers()["tracestate"] == state


def test_baggage_merges_into_a_single_outgoing_header():
    p = mtel.Propagation()
    existing = [("baggage", "tenant=;origin=edge"), ("Baggage", "team=a")]
    assert p.inject_headers(existing) == {"baggage": "tenant=;origin=edge,team=a"}
    request = httpx.Request("GET", "http://internal/next", headers=existing)
    httpx_hooks()["request"][0](request)
    assert request.headers.get_list("baggage") == ["tenant=;origin=edge,team=a"]
    with mtel.scope(tenant="local", user="U7"):
        merged = p.inject_headers(existing)
        assert merged == {"baggage": "tenant=;origin=edge,team=a,user=U7"}
        assert p.inject_headers(merged) == {}


def test_byte_headers_preserve_existing_members_and_opaque_values():
    p = mtel.Propagation()
    with p.receive({"baggage": b"user_id=U7", "traceparent": PARENT.encode("ascii")}):
        assert mtel.context() == {"user_id": "U7"}
        assert p.inject_headers({"Baggage": b"user_id=;own", "Traceparent": b""}) == {}
        assert p.inject_headers({"Baggage": b"opaque=\xff"}) == {"traceparent": PARENT}


def test_baggage_properties_follow_inherited_fields_only():
    p = mtel.Propagation()
    header = "post_id=P42;origin=edge;flag;tag=a%3Bb;tag=,user_id=U7;vendor=a=b"
    fields = {"post_id": "P42", "user_id": "U7"}
    rows = []
    app = mtel.Emitter("comments", sink=rows.append)
    with p.receive([("baggage", header)]):
        assert mtel.context() == fields
        app.event("comment.posted")
        assert rows[0]["context"] == fields
        for value in ("P42", "P43"):
            with mtel.scope(post_id=value):
                assert p.inject_headers()["baggage"] == f"post_id={value},user_id=U7;vendor=a=b"
        with p.receive([("baggage", "post_id=P9;other,extra=1;flag")]):
            assert p.inject_headers()["baggage"] == "extra=1;flag," + header
        assert p.inject_headers({"Baggage": "post_id=explicit;manual"}) == {
            "baggage": "post_id=explicit;manual,user_id=U7;vendor=a=b"
        }
        assert p.inject_headers()["baggage"] == header
    assert p.inject_headers() == {}


def test_baggage_property_validation_and_budget():
    p = mtel.Propagation()
    raw = "a=1;old,b=2; flag ; k = v ,c=3;bad name,d=4;q=%ZZ,e=5;x=bad\nvalue"
    with p.receive([("baggage", raw), ("baggage", "a=2,b=3;")]):
        assert p.inject_headers()["baggage"] == "a=2,b=2;flag;k=v"
    raw = "a=1;v=" + "x" * (8192 - 6)
    with p.receive([("baggage", raw)]):
        assert p.inject_headers()["baggage"] == raw
        assert p.inject_headers({"baggage": "b=2"}) == {}
    with p.receive({"baggage": raw + "x"}):
        assert not mtel.context()


def test_headers_round_trip_between_emitters():
    records = []
    app = mtel.Emitter("indexer", sink=records.append)
    propagation = mtel.Propagation()
    with mtel.scope(file_id="F=42"):
        headers = propagation.inject_headers({"traceparent": PARENT})
    with propagation.receive(headers):
        app.event("file.indexed")
    assert records[0]["context"] == {"file_id": "F=42"}
    assert not mtel.context()


def test_forwarding_is_independent_of_active_spans():
    from opentelemetry.trace import NonRecordingSpan, SpanContext, TraceFlags, use_span

    from monotelemetry import opentelemetry as otel

    plain, remote, active, first, second = [], [], [], [], []
    app = mtel.Emitter(
        sink=mtel.MultiSink(
            plain.append,
            mtel.TraceIdSink(remote.append),
            otel.SpanContextSink(active.append),
            mtel.TraceIdSink(otel.SpanContextSink(first.append)),
            otel.SpanContextSink(mtel.TraceIdSink(second.append)),
        )
    )
    wire = mtel.Propagation()
    headers = {"traceparent": PARENT, "tracestate": "vendor=1", "baggage": "post_id=P42"}
    span = SpanContext(123, 17, False, TraceFlags(1))
    with wire.receive(headers), use_span(NonRecordingSpan(span)):
        app.event("comment.posted")
        assert wire.inject_headers() == headers
        assert wire.inject_headers({"Traceparent": "owned"}) == {"baggage": "post_id=P42"}
        with mtel.scope(trace_id=""):
            app.event("comment.edited")
        with mtel.scope(span_id="other"):
            app.event("job.conflicting")
        with mtel.scope(span_id=f"{span.span_id:016x}"):
            app.event("job.matching")
    with use_span(NonRecordingSpan(span)):
        app.event("job.started")
    assert plain[0]["context"] == {"post_id": "P42"}
    assert not hasattr(plain[0]["source"], "trace")
    assert (
        remote[0]["context"] == first[0]["context"] == {"post_id": "P42", "trace_id": PARENT[3:35]}
    )
    pair = {"trace_id": f"{span.trace_id:032x}", "span_id": f"{span.span_id:016x}"}
    assert active[0]["context"] == second[0]["context"] == {"post_id": "P42", **pair}
    for rows in (plain, remote, active, first, second):
        assert rows[1]["context"] == {"post_id": "P42", "trace_id": ""}
    for rows in (first, second):
        assert rows[2]["context"] == {"post_id": "P42", "span_id": "other"}
        assert rows[3]["context"] == {"post_id": "P42", **pair}
    assert remote[4]["context"] == {}
    assert first[4]["context"] == pair
    extra = mtel.add_context(plain[0], "job", "J1")
    assert mtel.add_context(extra, "job", "J2")["context"]["job"] == "J1"
    assert "job" not in plain[0]["context"]


def test_events_and_propagation_do_not_load_opentelemetry():
    import subprocess
    import sys

    subprocess.run(
        [
            sys.executable,
            "-c",
            """
import sys
import monotelemetry as mtel

events = []
app = mtel.Emitter(sink=mtel.TraceIdSink(events.append))
wire = mtel.Propagation()
with wire.receive({"baggage": "post_id=P42"}):
    app.event("comment.posted")
    assert wire.inject_headers() == {"baggage": "post_id=P42"}
assert events[0]["context"] == {"post_id": "P42"}
assert "opentelemetry.trace" not in sys.modules
assert "opentelemetry.context" not in sys.modules
""",
        ],
        check=True,
    )
