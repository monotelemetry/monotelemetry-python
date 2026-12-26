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
                f"post_id={post};origin=edge;flag,trace_id=bad,traceparent=fake,tracestate=fake".encode(),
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


def test_invalid_and_existing_headers():
    p = mtel.Propagation()
    for header in [PARENT + "-extra", PARENT.replace(PARENT[3:35], "0" * 32), ""]:
        with p.receive([("traceparent", header), ("tracestate", "v=1")]):
            assert p.inject_headers() == {}
    with p.receive([("traceparent", PARENT), ("tracestate", "v=1,v=2")]):
        assert p.inject_headers() == {"traceparent": PARENT}
        assert p.inject_headers([("Traceparent", "existing")]) == {}
        assert mtel.Propagation(trace_context=False).inject_headers() == {}


def test_future_trace_version_and_vendor_state():
    p = mtel.Propagation()
    future = "01-" + PARENT[3:] + "-extension"
    state = "a=one, ,1@vendor=two"
    with p.receive([("traceparent", future), ("tracestate", state)]):
        assert p.inject_headers() == {"traceparent": future, "tracestate": state}
    for invalid in ["a =one", "a=one,a=two", "a=one\n"]:
        with p.receive([("traceparent", future), ("tracestate", invalid)]):
            assert p.inject_headers() == {"traceparent": future}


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


def test_trace_opt_out_keeps_baggage_in_both_directions():
    trace = mtel.Propagation()
    baggage = mtel.Propagation(trace_context=False)
    headers = [("traceparent", PARENT), ("tracestate", "a=one"), ("baggage", "a=1,b=2")]
    with baggage.receive(headers):
        assert trace.inject_headers() == {"baggage": "a=1,b=2"}
    with trace.receive(headers):
        assert baggage.inject_headers() == {"baggage": "a=1,b=2"}


def test_baggage_properties_follow_inherited_fields_only():
    p = mtel.Propagation(trace_context=False)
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
