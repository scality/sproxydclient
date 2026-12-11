# nodeJS sproxyd client API

[![CircleCI][badgepub]](https://circleci.com/gh/scality/sproxydclient)
[![Scality CI][badgepriv]](http://ci.ironmann.io/gh/scality/sproxydclient)

## Contributing

In order to contribute, please follow the
[Contributing Guidelines](
https://github.com/scality/Guidelines/blob/master/CONTRIBUTING.md).

## Usage

### Installation

```shell
npm install --save scality/sproxydclient
```

### API

The client API consists of a class handling basic operations on its side,
using a callback to return whatever value is needed.

#### Initialisation

opts is an optional parameter, that will evolve to an array of connectors.

```es6
var SproxydClient = require('sproxydclient');

var opts = {
    hostname: 'example.com',
    port: '81',
    path: '/proxy/arc/',
};

var client = new SproxydClient(opts);
```

#### PUT

```es6
assert(stream instanceof stream.Readable);
Client.put(stream: stream.Readable, size: number, (err: Error, key: string) => {});
```

#### GET

```es6
Client.get(key: string, (err: Error, stream: http.IncomingMessage) => {});
```

#### DELETE

```es6
Client.delete(key: string, (err: Error) => {});
```

## Request ids and tracing

Each request carries the caller's request uids in `X-Scal-Request-Uids`, and
sproxyd writes them in its log line for the operation (`request_uids="..."`).
This header does not start a trace.

Trace context goes in the W3C `traceparent` header. The client does not set
it itself: the caller's OpenTelemetry HTTP instrumentation injects it into
outgoing requests. In CloudServer, `OTEL_TRUSTED_HOSTS` must include the
sproxyd hosts (for example `sproxyd-1:81,sproxyd-2:81`), or CloudServer does
not send `traceparent` to sproxyd and the sproxyd spans are not joined to the
S3 trace. On the sproxyd side, `tracer.enable_external` must be on.

`X-Scal-Trace-Ids` is no longer sent: sproxyd only accepts numeric
`<trace id>-<span id>` values in it, so a request uid there was ignored.

## TODO

The API is still in its infancy stages. We need to:
- Detect said failures before sending our requests (Phi accrual detector)

[badgepub]: https://circleci.com/gh/scality/sproxydclient.svg?style=svg
[badgepriv]: http://ci.ironmann.io/gh/scality/sproxydclient.svg?style=shield&circle-token=06bf5c091353d80a1296682f78ea08aeb986ce83
