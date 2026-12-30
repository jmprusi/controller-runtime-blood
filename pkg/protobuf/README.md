# controller_runtime.protobuf

A pure Blood decoder for the Kubernetes protobuf wire format. The runtime
uses it for opted-in full-object GET and paginated LIST requests. Operators
normally set `ctrl.Config.protobuf = true` or call `api.use_protobuf(true)`.
JSON remains the default. Neither Go nor a schema compiler is required to
build or use this package.

## Decode an envelope

The package exposes two functions. `supports(version, kind)` checks an
exact external Kubernetes type. `decode(bytes, version, kind, limit)`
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

[Message decoding](message.blood) preserves field numbers, embedded fields,
maps, list order and the distinction between an absent field and an
explicit zero. [Scalar decoding](scalar.blood) preserves signed 64-bit
integers without conversion through a float. It handles byte strings,
quantities, IntOrString, Time, MicroTime, FieldsV1 and RawExtension.
An empty root collection uses `items: []` so that a caller can iterate it.

## Scope and limits

- The [schema](schema.blood) contains 320 external version and kind pairs
  and 1,174 distinct messages from the pinned Kubernetes v0.37.4 modules.
  The set includes list kinds and historical versions. A particular API
  server will serve only a subset.
- The supplied byte limit applies separately to the uncompressed wire
  message and the JSON result. The decoder caps both at 64 MiB. It
  limits nesting to 48 message levels and budgets 524,288 fields per
  envelope. Packed scalars also consume one budget unit per payload byte.
- Unknown fields, unsupported inner encodings, mismatched types, duplicate
  singular fields, duplicate map keys and malformed embedded JSON fail
  decoding. Use JSON for newer schemas if the server adds fields outside
  the pinned table. A malformed binary response never triggers a silent
  second request.
- This module decodes reads. Binary writes, custom schemas and framed
  watch events are outside its scope.

## Check the schema

From the full development checkout, `make test-protobuf` checks the table
against client-go and compares two serialized examples of each registered
type. `make test-envtest` also checks the actual HTTP negotiation and
continuation requests against a disposable Kubernetes API server.

After changing the pinned Kubernetes version, regenerate the table in
the development checkout, review its diff and run both checks.

```sh
UPDATE_WIRE_SCHEMA=1 go test -C test -count=1 -run '^TestSchema$' ./wirecontract
make test-protobuf
make test-envtest
```

The Go reference uses the pinned Kubernetes type and JSON field tags. Only
the generated Blood table ships in the SDK alongside the native decoder.
