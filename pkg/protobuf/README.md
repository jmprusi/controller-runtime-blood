# controller_runtime.protobuf

A pure Blood codec for the Kubernetes protobuf wire format. The runtime
uses it for GET, paginated LIST, WATCH and PATCH replies when
`ctrl.Config.protobuf` is enabled. Set `ctrl.Config.protobuf_writes`
separately for CREATE and UPDATE. When the parent and discovered
subresource types match, GET and PATCH can receive protobuf on `/status`
and `/scale`. PUT can send protobuf on those endpoints. JSON, merge and
strategic patches and server-side apply keep their original request
formats. The scale payload
uses `autoscaling/v1` `Scale`. JSON remains the default. The [client guide](https://github.com/jmprusi/controller-runtime-blood/blob/main/docs/client.md#send-protobuf-creates-and-updates)
shows both options. The SDK needs no Go or schema compiler.

When a custom endpoint serves a registered payload, a
[SubresourceContract](https://github.com/jmprusi/controller-runtime-blood/blob/main/docs/client.md#bind-a-protobuf-subresource-at-runtime)
can opt in to protobuf for just that binding. A Kubernetes Scale on a
custom resource can use the built-in Scale codec. The parent stays on JSON.

Registered subresources that accept the parent type also support binary PUT
for Namespace finalization, CertificateSigningRequest approval, Pod resize and
Pod ephemeral containers. The latter three accept protobuf GET and PATCH
replies. See the [subresource matrix](https://github.com/jmprusi/controller-runtime-blood/blob/main/docs/client.md#use-the-parent-type-on-a-named-subresource).

Binary POST also supports the seven registered create-only collections
and Pod binding, Pod eviction and ServiceAccount token subresources.
The [action guide](https://github.com/jmprusi/controller-runtime-blood/blob/main/docs/client.md#send-create-only-requests)
lists the request types. Discovery must confirm each mapping.

## Decode an envelope

`supports(version, kind)` checks an exact external Kubernetes type. `decode(bytes, version, kind, limit)`
returns a complete JSON document or `Invalid`. The decoder takes bytes
after HTTP decompression. Supply the collection kind, for example
`ConfigMapList`, when decoding a page.

```blood
let raw = controller_runtime.protobuf.decode(bytes, "v1", "ConfigMap", 8 * 1024 * 1024)?
```

The [envelope reader](codec.blood) verifies the four-byte Kubernetes prefix,
the `runtime.Unknown` wrapper and the expected group, version and kind.
Kubernetes may send a v1 Status instead of a resource. The client validates
the response identity and status after decoding and keeps the HTTP status
and retry information. The error type contains no response bytes.

For an independent envelope without an expected type, call
`decode_any(bytes, limit)?`. It resolves the version and kind from the
envelope and rejects types outside the registry. The [runtime decoder](https://github.com/jmprusi/controller-runtime-blood/blob/main/docs/client.md#decode-a-detached-kubernetes-document)
also accepts JSON and supports typed bindings.

[Message decoding](message.blood) preserves field numbers, embedded fields,
maps, list order and the distinction between an absent field and an
explicit zero. [Scalar decoding](scalar.blood) preserves signed 64-bit
integers without conversion through a float. It handles byte strings,
quantities, IntOrString, Time, MicroTime, FieldsV1 and RawExtension.
An empty root collection uses `items: []` so that a caller can iterate it.

## Encode an object

```blood
let raw = r#"{"metadata":{"name":"example","namespace":"dev"},"data":{"key":"value"}}"#
let bytes = controller_runtime.protobuf.encode(raw, "v1", "ConfigMap", 8 * 1024 * 1024)?
```

The [encoder](encode.blood) uses the same table as the decoder. A caller
supplies the API version and kind. When the input also includes them,
both must agree. The encoder preserves optional false and zero fields,
parses signed integers at their declared width and accepts base64 for byte
fields. A missing byte-map value decodes as an empty string, following
the pinned Go unmarshaler. A zero timestamp in a map decodes as `null`.
Time uses whole seconds and MicroTime uses six fractional digits.
A value with unsupported precision fails before any write.

## Decode a watch stream

A response with `application/vnd.kubernetes.protobuf;stream=watch` contains
a sequence of [length-prefixed frames](watch.blood). The four-byte
big-endian length covers the raw `metav1.WatchEvent`. Its object field
carries the Kubernetes envelope inside a `RawExtension`.

1. Call `watch_size(bytes, limit)` on the buffered prefix. A partial length
   or body returns `.None`. A zero or oversized declaration fails immediately.
2. Pass exactly the returned number of bytes, including the four-byte
   prefix, to `decode_watch(frame, version, kind, limit)`. For a metadata
   projection, use `meta.k8s.io/v1` and `PartialObjectMetadata`.
3. Consume that frame only. At EOF, leftover bytes mean a truncated event.

The output has `type` and `object` fields. Only an `ERROR` event accepts a
v1 Status in place of the requested object. The client treats a non-2xx
handshake as an ordinary API response, without watch framing.

## Scope and limits

- The [schema](schema.blood) contains 324 external version and kind pairs
  and 1,200 distinct messages from the pinned Kubernetes v0.37.4 modules.
  The set includes list kinds and historical versions. A particular API
  server will serve only a subset.
- The supplied byte limit applies separately to the uncompressed wire
  message and the JSON representation. The codec caps both at 64 MiB. It
  limits nesting to 48 message levels and budgets 524,288 fields per
  envelope. Packed scalars also consume one budget unit per payload byte.
- Unknown fields, unsupported inner encodings, mismatched types, duplicate
  singular fields, duplicate map keys and malformed embedded JSON fail
  decoding. Use JSON for newer schemas if the server adds fields outside
  the pinned table. A malformed binary response never triggers a silent
  second request.
- The v1 definitions of `CustomResourceDefinition` and `APIService` and
  their list types have registered schemas. A CRD's defaults, enum values
  and examples carry embedded JSON. The encoder checks that schema bounds
  and `multipleOf` round-trip through the wire's 64-bit floating-point format.
  Use JSON for a decimal the encoder rejects. [Schema cases](extensions_test.blood)
- A metadata-only read or watch uses the built-in metadata schema even
  when the target is a custom resource. Full custom schemas are outside
  the registered type table.

## Check the schema

From the full development checkout, `make test-protobuf` checks the table
against client-go and compares an empty and populated example of each
type in both directions. The Go serializer decodes Blood output without
type hints. The suite also covers map defaults and framed watch events.
`make test-envtest` checks HTTP negotiation, pagination, watch recovery
and persisted changes against a disposable Kubernetes API server.

After changing the pinned Kubernetes version, regenerate the table in
the development checkout, review its diff and run both checks.

```sh
UPDATE_WIRE_SCHEMA=1 go test -C test -count=1 -run '^TestSchema$' ./wirecontract
make test-protobuf
make test-envtest
```

The Go reference uses the pinned Kubernetes type and JSON field tags. Only
the generated Blood table ships in the SDK alongside the native codec.
