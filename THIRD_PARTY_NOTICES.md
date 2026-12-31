# Third-party notices

## Blood libraries

The runtime uses [Anomaly's Blood v0.0.25](https://github.com/anomalyco/blood/tree/v0.0.25).
The portable workspace includes YAML and protobuf, an HTTP/1 and HTTP/2
codec subset, and TLS with local client and server authentication changes. The TLS
extension lives in `scripts/blood-tls-client/` in the development checkout.
Each exported dependency retains its original license. The following notice
applies to the Anomaly components.

MIT License

Copyright (c) 2026 Anomaly

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.

## Kubernetes API schema

[The decoder table](pkg/protobuf/schema.blood) is generated from external
type and field declarations in the Kubernetes `api`, `apimachinery`,
`client-go`, `apiextensions-apiserver` and `kube-aggregator` modules at
v0.37.4. Copyright The Kubernetes Authors. The upstream projects are
distributed under the [Apache License 2.0](LICENSE). The table records the
field numbers, JSON names, type references and omission rules used for the
native Blood implementation. The Go comparison code stays under `test/`.

## Development tools

The Go reference and test harness use the modules and versions recorded in
`test/go.mod` and `test/go.sum`. The Go module cache, Go executables, Blood compiler,
Kubernetes API server, kubectl and etcd are excluded from the source archives.
Those tools and their dependencies retain their respective licenses.
