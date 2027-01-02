import asyncio

import httpx

import monotelemetry as mtel
from monotelemetry.http import ASGI, mount_httpx
from monotelemetry.tracecontext import TraceIdSink

PARENT = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00"


def test_trace_pair_is_scoped_to_the_request_and_output():
    plain = []
    enriched = []
    first = mtel.Emitter("comments", sink=plain.append)
    second = mtel.Emitter("comments", sink=TraceIdSink(enriched.append))

    async def app(scope, receive, send):
        await asyncio.sleep(0)
        post = mtel.context()["post_id"]
        with mtel.scope(comment_id="C7"):
            first.event(post)
            second.event(post)

            def handle(request):
                assert request.headers["traceparent"] == PARENT.replace("4bf9", post)
                assert request.headers["tracestate"] == "vendor=" + post
                assert (
                    request.headers["baggage"] == f"comment_id=C7,post_id={post};origin=edge;flag"
                )
                return httpx.Response(307, headers={"location": "https://external/"})

            def external(request):
                assert not {"baggage", "traceparent", "tracestate"}.intersection(request.headers)
                return httpx.Response(200)

            async with httpx.AsyncClient(
                transport=httpx.MockTransport(handle),
                mounts={"https://external": httpx.MockTransport(external)},
                follow_redirects=True,
            ) as client:
                mount_httpx(client)
                response = await client.post("http://internal/next")
                assert response.status_code == 200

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
        assert mtel.inject_headers() == {}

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
    headers = {
        "baggage": "spanId=app,trace_id=custom;flag,traceparent=local,tracestate=opaque",
        "traceparent": PARENT,
        "tracestate": "vendor=one",
    }
    events = []
    emitter = mtel.Emitter("comments", sink=TraceIdSink(events.append))
    with mtel.receive(headers):
        emitter.event("comment.posted")
        assert mtel.inject_headers() == headers
        assert events[0]["context"]["trace_id"] == "custom"


def test_invalid_and_existing_headers():
    for header in [PARENT + "-extra", PARENT.replace(PARENT[3:35], "0" * 32), ""]:
        with mtel.receive([("traceparent", header), ("tracestate", "v=1")]):
            assert mtel.inject_headers() == {}
    with mtel.receive([("traceparent", PARENT), ("tracestate", "v=1,v=2")]):
        assert mtel.inject_headers() == {"traceparent": PARENT}
        assert mtel.inject_headers([("Traceparent", "existing")]) == [("Traceparent", "existing")]


def test_unsupported_version_clears_inherited_trace():
    future = "01" + PARENT[2:]
    with mtel.receive({"traceparent": PARENT, "tracestate": "a=outer"}):
        for raw in (future, future + "-extension", "ff" + PARENT[2:]):
            with mtel.receive({"traceparent": raw, "tracestate": "a=inner"}):
                assert mtel.inject_headers() == {}


def test_trace_relay_preserves_valid_state():
    state = "a=one, ,1@vendor=two"
    with mtel.receive([("traceparent", PARENT), ("tracestate", state)]):
        assert mtel.inject_headers() == {"traceparent": PARENT, "tracestate": state}
    for invalid in ["a =one", "a=one,a=two", "a=one\n"]:
        with mtel.receive([("traceparent", PARENT), ("tracestate", invalid)]):
            assert mtel.inject_headers() == {"traceparent": PARENT}


def test_injection_requires_room_for_all_missing_members():
    members = [f"k{i}=x" for i in range(63)]
    with mtel.receive({"traceparent": PARENT}), mtel.scope(a="1", b="="):
        existing = [("baggage", ",".join(members[:-1])), ("baggage", members[-1])]
        assert mtel.inject_headers(existing) == [*existing, ("traceparent", PARENT)]
        members[0] = "a=;origin=edge"
        full = mtel.inject_headers({"baggage": ",".join(members)})
        assert full["baggage"] == ",".join(members) + ",b=%3D"
        assert mtel.inject_headers(full) == full

        suffix = ",a=1,b=%3D"
        prefix = "x=" + "z" * (8192 - 2 - len(suffix))
        assert mtel.inject_headers({"baggage": prefix})["baggage"] == prefix + suffix
        assert mtel.inject_headers({"baggage": prefix + "z"}) == {
            "baggage": prefix + "z",
            "traceparent": PARENT,
        }
        with mtel.scope(c="x" * 8193):
            assert mtel.inject_headers() == {"traceparent": PARENT}


def test_combined_header_limits_and_bad_encoding():
    full = ",".join(f"k{i}=ok" for i in range(64))
    with mtel.receive({"Baggage": full}):
        assert len(mtel.context()) == 64
    with mtel.receive([("baggage", full), ("baggage", "more=1")]):
        assert not mtel.context()
    wide = "b=" + "中" * 3000
    with mtel.receive([("baggage", "a=1"), ("baggage", wide)]):
        assert not mtel.context()
    with mtel.scope(user="U7"):
        assert mtel.inject_headers({"baggage": wide}) == {"baggage": wide}
    with mtel.receive({"baggage": "valid=1,bad=%ZZ,utf=%FF"}):
        assert mtel.context() == {"valid": "1", "utf": "\ufffd"}
    state = "," + ",".join(f"k{i}={'x' * 20}" for i in range(32))
    with mtel.receive([("traceparent", PARENT), ("tracestate", state)]):
        assert mtel.inject_headers()["tracestate"] == state


def test_baggage_merges_into_a_single_outgoing_header():
    existing = [("baggage", "tenant=;origin=edge"), ("Baggage", "team=a")]
    assert mtel.inject_headers(existing) == [("baggage", "tenant=;origin=edge,team=a")]
    with httpx.Client(
        transport=httpx.MockTransport(lambda request: httpx.Response(200)),
        event_hooks={"request": [lambda request: request.headers.update(existing)]},
    ) as client:
        mount_httpx(client)
        response = client.get("http://internal/next")
        assert response.request.headers.get_list("baggage") == ["tenant=;origin=edge,team=a"]
    with mtel.scope(tenant="local", user="U7"):
        merged = mtel.inject_headers(existing)
        assert merged == [("baggage", "tenant=;origin=edge,team=a,user=U7")]
        assert mtel.inject_headers(merged) == merged


def test_byte_headers_preserve_existing_members_and_opaque_values():
    with mtel.receive({"baggage": b"user_id=U7", "traceparent": PARENT.encode("ascii")}):
        assert mtel.context() == {"user_id": "U7"}
        assert mtel.inject_headers({"Baggage": b"user_id=;own", "Traceparent": b""}) == {
            "Baggage": b"user_id=;own",
            "Traceparent": b"",
        }
        assert mtel.inject_headers({"Baggage": b"opaque=\xff"}) == {
            "Baggage": b"opaque=\xff",
            "traceparent": PARENT,
        }


def test_baggage_properties_follow_inherited_fields_only():
    header = "post_id=P42;origin=edge;flag;tag=a%3Bb;tag=,user_id=U7;vendor=a=b"
    fields = {"post_id": "P42", "user_id": "U7"}
    rows = []
    app = mtel.Emitter("comments", sink=rows.append)
    with mtel.receive([("baggage", header)]):
        assert mtel.context() == fields
        app.event("comment.posted")
        assert rows[0]["context"] == fields
        for value in ("P42", "P43"):
            with mtel.scope(post_id=value):
                assert mtel.inject_headers()["baggage"] == f"post_id={value},user_id=U7;vendor=a=b"
        with mtel.receive([("baggage", "post_id=P9;other,extra=1;flag")]):
            assert mtel.inject_headers()["baggage"] == "extra=1;flag," + header
        assert mtel.inject_headers({"Baggage": "post_id=explicit;manual"}) == {
            "Baggage": "post_id=explicit;manual,user_id=U7;vendor=a=b"
        }
        assert mtel.inject_headers()["baggage"] == header
    assert mtel.inject_headers() == {}


def test_baggage_property_validation_and_budget():
    raw = "a=1;old,b=2; flag ; k = v ,c=3;bad name,d=4;q=%ZZ,e=5;x=bad\nvalue"
    with mtel.receive([("baggage", raw), ("baggage", "a=2,b=3;")]):
        assert mtel.inject_headers()["baggage"] == "a=2,b=2;flag;k=v"
    raw = "a=1;v=" + "x" * (8192 - 6)
    with mtel.receive([("baggage", raw)]):
        assert mtel.inject_headers()["baggage"] == raw
        assert mtel.inject_headers({"baggage": "b=2"}) == {"baggage": "b=2"}
    with mtel.receive({"baggage": raw + "x"}):
        assert not mtel.context()


def test_headers_round_trip_between_emitters():
    records = []
    app = mtel.Emitter("indexer", sink=records.append)
    with mtel.scope(file_id="F=42"):
        headers = mtel.inject_headers({"traceparent": PARENT})
    with mtel.receive(headers):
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
            TraceIdSink(remote.append),
            otel.SpanContextSink(active.append),
            TraceIdSink(otel.SpanContextSink(first.append)),
            otel.SpanContextSink(TraceIdSink(second.append)),
        )
    )
    headers = {"traceparent": PARENT, "tracestate": "vendor=1", "baggage": "post_id=P42"}
    span = SpanContext(123, 17, False, TraceFlags(1))
    with mtel.receive(headers), use_span(NonRecordingSpan(span)):
        app.event("comment.posted")
        assert mtel.inject_headers() == headers
        assert mtel.inject_headers({"Traceparent": "owned"}) == {
            "Traceparent": "owned",
            "baggage": "post_id=P42",
        }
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
    assert remote[3]["context"] == {"post_id": "P42", "span_id": pair["span_id"]}
    for rows in (first, second):
        assert rows[2]["context"] == {"post_id": "P42", "span_id": "other"}
        assert rows[3]["context"] == {"post_id": "P42", **pair}
    assert remote[4]["context"] == {}
    assert first[4]["context"] == pair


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
from monotelemetry.tracecontext import TraceIdSink

events = []
app = mtel.Emitter(sink=TraceIdSink(events.append))
with mtel.receive({"baggage": "post_id=P42"}):
    app.event("comment.posted")
    assert mtel.inject_headers() == {"baggage": "post_id=P42"}
assert events[0]["context"] == {"post_id": "P42"}
assert "opentelemetry.trace" not in sys.modules
assert "opentelemetry.context" not in sys.modules
""",
        ],
        check=True,
    )


def test_injection_copies_headers_and_preserves_unrelated_repeated_metadata():
    original = {"Authorization": "token", "Baggage": "tenant=acme", "baggage": "team=a"}
    pairs = [("custom-bin", b"\xff"), ("custom-bin", b"second"), ("TraceState", "v=1")]
    with mtel.receive({"traceparent": PARENT}), mtel.scope(file_id="F42"):
        outgoing = mtel.inject_headers(original)
        assert outgoing == {
            "Authorization": "token",
            "Baggage": "tenant=acme,team=a,file_id=F42",
            "traceparent": PARENT,
        }
        assert mtel.inject_headers(outgoing) == outgoing
        assert mtel.inject_headers(iter(pairs)) == [*pairs, ("baggage", "file_id=F42")]
    assert original == {"Authorization": "token", "Baggage": "tenant=acme", "baggage": "team=a"}


def test_protocol_options_preserve_existing_headers_and_local_context():
    parent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
    headers = {"baggage": "a=b", "traceparent": parent}
    with mtel.receive(headers):
        assert mtel.inject_headers(baggage=False) == {"traceparent": parent}
        assert mtel.inject_headers(trace_context=False) == {"baggage": "a=b"}
        assert mtel.inject_headers({"baggage": "x=y"}, baggage=False, trace_context=False) == {
            "baggage": "x=y"
        }
    with mtel.receive(headers, trace_context=False):
        assert mtel.inject_headers() == {"baggage": "a=b"}
    with mtel.receive(headers, baggage=False):
        assert mtel.inject_headers() == {"traceparent": parent}


def test_inject_ignores_malformed_members_when_checking_existing_keys():
    with mtel.scope(id="local"):
        for invalid in ("id", "id=%ZZ", "id=bad;=unknown"):
            merged = mtel.inject_headers({"baggage": invalid})
            assert merged["baggage"] == f"{invalid},id=local"
            assert mtel.inject_headers(merged) == merged


def test_trace_id_sink_leaves_unlinked_span_summaries_alone():
    records = []
    with (
        mtel.Emitter(sink=TraceIdSink(records.append)) as app,
        mtel.receive({"traceparent": PARENT}),
    ):
        app.event("span", span_name="read", kind="internal")
        app.event("span")
    assert [r["context"] for r in records] == [{}, {"trace_id": PARENT[3:35]}]
