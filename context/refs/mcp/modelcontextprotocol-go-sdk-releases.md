---
url: https://github.com/modelcontextprotocol/go-sdk/releases
title: Releases · modelcontextprotocol/go-sdk · GitHub
saved_at: "2026-12-01T08:40:10Z"
description: "The official Go SDK for Model Context Protocol servers and clients. Maintained in collaboration with Google. - Releases · modelcontextprotocol/go-sdk"
---

# Releases · modelcontextprotocol/go-sdk · GitHub

## v1.9.0

_**This release is equivalent to v1.9.0-pre.1. Thank you to those who tested the pre-release.**_

In this release we introduce fixes, hardening, and small API additions on top of [v1.8.0](https://github.com/modelcontextprotocol/go-sdk/releases/tag/v1.8.0). It adds no new protocol revision: `2026-07-28` remains the newest version the SDK negotiates.

Most changes tighten spec compliance (standard JSON-RPC error codes, exact JSON number decoding without `float64` rounding, SEP-2243 HTTP headers, MRTR, and OAuth/OIDC validation), bound peer-controlled inputs, and add hooks for stream keep-alives, per-session notifications, and middleware.

Eight new `MCPGODEBUG` flags let you revert individual behavior changes, and seven flags from `v1.7.0` are removed as scheduled; see below.

## Hardening

HTTP clients no longer follow cross-origin or method-changing redirects unless the `http.Client` sets its own `CheckRedirect` ( `StreamableClientTransport`, `SSEClientTransport`, and OAuth requests). The stdio frame cap now holds across arbitrary read boundaries, `CommandTransport` gains `MaxLineLength`, `StreamableClientTransport` applies `DefaultMaxEventSize` when unset, and `ParseWWWAuthenticate` runs in linear time. On the client, the `prompts/list`, `resources/list`, `resources/templates/list`, and `resources/read` caches are capped at 512 entries each and no longer retain results with `ttlMs <= 0`.

- mcp: restrict HTTP client redirects to same origin to prevent cross-origin redirect by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1440](https://github.com/modelcontextprotocol/go-sdk/pull/1440))
- mcp: make the ioConn frame cap independent of read boundaries by [@Tangerg](https://github.com/Tangerg) ( [#1510](https://github.com/modelcontextprotocol/go-sdk/pull/1510))
- fix(mcp): default maxEventSize not used by [@yarolegovich](https://github.com/yarolegovich) ( [#1457](https://github.com/modelcontextprotocol/go-sdk/pull/1457))
- mcp: add MaxLineLength to CommandTransport by [@beatcracker](https://github.com/beatcracker) ( [#1333](https://github.com/modelcontextprotocol/go-sdk/pull/1333))
- oauthex: parse WWW-Authenticate in linear time by [@jyotir-aditya](https://github.com/jyotir-aditya) ( [#1456](https://github.com/modelcontextprotocol/go-sdk/pull/1456))
- mcp: cap the client caches and stop retaining uncacheable results by [@Assertive-xxh](https://github.com/Assertive-xxh) ( [#1527](https://github.com/modelcontextprotocol/go-sdk/pull/1527))
- mcp: reject unencoded non-ASCII characters in Mcp-Param headers by [@luiacuaniello](https://github.com/luiacuaniello) ( [#1521](https://github.com/modelcontextprotocol/go-sdk/pull/1521))
- mcp: restrict x-mcp-header annotations to properties reachable via properties keys alone by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1515](https://github.com/modelcontextprotocol/go-sdk/pull/1515))
- fix(mcp): disabled client capabilities exposing roots by [@yarolegovich](https://github.com/yarolegovich) ( [#1460](https://github.com/modelcontextprotocol/go-sdk/pull/1460))
- internal/util: match "localhost" case-insensitively in IsLoopback by [@akshita317](https://github.com/akshita317) ( [#1316](https://github.com/modelcontextprotocol/go-sdk/pull/1316))

## Streams, per-session notifications, and middleware APIs

`StreamableHTTPOptions.StreamKeepAlive` sends periodic SSE comments on idle POST response streams (30s by default; negative disables) so proxies do not drop `subscriptions/listen` or slow calls.

`ServerSession.NotifyToolListChanged`, `NotifyPromptListChanged`, `NotifyResourceListChanged`, and `NotifyResourceUpdated` notify a single `2026-07-28` session's open `subscriptions/listen` streams.

`StreamableHTTPOptions.OnRequestSummary`, `HasParams`, and `Request.GetID` ( `ClientRequest.ID` / `ServerRequest.ID`) expose request metadata to middleware and observability hooks.

`ClientSession.Discover`, `ParseURLElicitationRequiredError`, and `Annotations.SetPriority` / `HasPriority` (to serialize an explicit `0` priority).

- mcp: add StreamableHTTPOptions.StreamKeepAlive for periodic SSE comments on idle streams by [@yhxlele](https://github.com/yhxlele) ( [#1232](https://github.com/modelcontextprotocol/go-sdk/pull/1232))
- mcp: enable stream keep-alive for general POST requests by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1477](https://github.com/modelcontextprotocol/go-sdk/pull/1477))
- mcp: add per session list changed notifications by [@nahapetyan-serob](https://github.com/nahapetyan-serob) ( [#1511](https://github.com/modelcontextprotocol/go-sdk/pull/1511))
- mcp: add ServerSession.NotifyResourceUpdated by [@nahapetyan-serob](https://github.com/nahapetyan-serob) ( [#1524](https://github.com/modelcontextprotocol/go-sdk/pull/1524))
- mcp: expose streamable HTTP request summaries by [@CaliLuke](https://github.com/CaliLuke) ( [#1101](https://github.com/modelcontextprotocol/go-sdk/pull/1101))
- mcp: add HasParams so middleware can tell whether params are present by [@jmrplens](https://github.com/jmrplens) ( [#1269](https://github.com/modelcontextprotocol/go-sdk/pull/1269))
- mcp: expose the JSON-RPC request id to receiving middleware by [@xianshujun](https://github.com/xianshujun) ( [#1464](https://github.com/modelcontextprotocol/go-sdk/pull/1464))
- mcp: export cs.Discover for server/discover by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1428](https://github.com/modelcontextprotocol/go-sdk/pull/1428))
- mcp: add ParseURLElicitationRequiredError by [@QuentinBisson](https://github.com/QuentinBisson) ( [#1495](https://github.com/modelcontextprotocol/go-sdk/pull/1495))
- mcp: add explicit priority handling to Annotations to support serializing a value of zero by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1320](https://github.com/modelcontextprotocol/go-sdk/pull/1320))

## Behavior changes guarded by MCPGODEBUG

The new flags below revert the corresponding change (except `demotesessionlifecyclelog`, which is opt-in). All will be removed in **v1.11.0**; see [docs/mcpgodebug.md](https://github.com/modelcontextprotocol/go-sdk/blob/main/docs/mcpgodebug.md) for details.

- **`structuredcontentfloat64=1`** — decode numbers in `CallToolResult.StructuredContent` as `float64` instead of `json.Number` ( [#1239](https://github.com/modelcontextprotocol/go-sdk/pull/1239)).
- **`disablepromptargsvalidation=1`** — call the prompt handler even when a required argument is missing instead of returning `-32602` ( [#1297](https://github.com/modelcontextprotocol/go-sdk/pull/1297)).
- **`allowmissingclientparams=1`** — accept `elicitation/create`, `notifications/elicitation/complete`, and `notifications/resources/updated` with missing or `null` params ( [#1315](https://github.com/modelcontextprotocol/go-sdk/pull/1315)).
- **`nopreinitinvalidrequest=1`** — refuse pre- `initialize` requests on legacy sessions with code `0` instead of `-32600` ( [#1393](https://github.com/modelcontextprotocol/go-sdk/pull/1393)).
- **`nointernalerrorcode=1`** — send handler errors carrying no code with code `0` instead of `-32603` ( [#1407](https://github.com/modelcontextprotocol/go-sdk/pull/1407)).
- **`fatalnewprotocolerrors=1`** — fail the streamable client connection when an independent `2026-07-28` request fails ( [#1353](https://github.com/modelcontextprotocol/go-sdk/pull/1353)).
- **`followallredirects=1`** — follow cross-origin and method-changing HTTP redirects ( [#1440](https://github.com/modelcontextprotocol/go-sdk/pull/1440)).
- **`demotesessionlifecyclelog=1`** _(opt-in)_ — emit per-session lifecycle logs at debug level instead of info ( [#1208](https://github.com/modelcontextprotocol/go-sdk/pull/1208)).

Options below were removed, according to plan:

- `customresnotfounderrcode`
- `hintomitempty`
- `allowsessionsinstateless`
- `nomethodnotfoundcodeinerror`
- `noprotocolerrorbody`
- `nowrapinvalidparams`
- `disablecompleteparamsvalidation`

The removal of `plaintextstatefulrejection` and `blockingcancelnotify`, added in v1.8.0, was postponed to **v1.10.0**.

## Other Changes to the SDK

Spec compliance, JSON numbers, and SEP-2243 headers:

- mcp: preserve structured content number precision by [@CaliLuke](https://github.com/CaliLuke) ( [#1239](https://github.com/modelcontextprotocol/go-sdk/pull/1239))
- mcp: preserve number precision during schema validation by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1462](https://github.com/modelcontextprotocol/go-sdk/pull/1462))
- fix: support exact JSON number decoding for large request IDs above 2^53 by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1401](https://github.com/modelcontextprotocol/go-sdk/pull/1401))
- mcp: preserve explicit null structured content across transport by [@Tangerg](https://github.com/Tangerg) ( [#1285](https://github.com/modelcontextprotocol/go-sdk/pull/1285))
- mcp: omit structured output from error results by [@Ilyuha888](https://github.com/Ilyuha888) ( [#1397](https://github.com/modelcontextprotocol/go-sdk/pull/1397))
- internal/json: decode in place instead of through a streaming Decoder by [@raveesh-me](https://github.com/raveesh-me) ( [#1454](https://github.com/modelcontextprotocol/go-sdk/pull/1454))
- mcp: reject prompts/get requests missing a required argument by [@po-et](https://github.com/po-et) ( [#1297](https://github.com/modelcontextprotocol/go-sdk/pull/1297))
- mcp: reject server messages missing required params on the client by [@fadiroot](https://github.com/fadiroot) ( [#1315](https://github.com/modelcontextprotocol/go-sdk/pull/1315))
- mcp: answer a request sent before initialize with Invalid Request by [@talhayme](https://github.com/talhayme) ( [#1393](https://github.com/modelcontextprotocol/go-sdk/pull/1393))
- mcp: refuse a call on a legacy session before initialize by [@jmrplens](https://github.com/jmrplens) ( [#1273](https://github.com/modelcontextprotocol/go-sdk/pull/1273))
- mcp: send handler errors that carry no c...

[Read more](https://github.com/modelcontextprotocol/go-sdk/releases/tag/v1.9.0)

## v1.9.0-pre.1

Pre-release

In this release we introduce fixes, hardening, and small API additions on top of [v1.8.0](https://github.com/modelcontextprotocol/go-sdk/releases/tag/v1.8.0). It adds no new protocol revision: `2026-07-28` remains the newest version the SDK negotiates.

Most changes tighten spec compliance (standard JSON-RPC error codes, exact JSON number decoding without `float64` rounding, SEP-2243 HTTP headers, MRTR, and OAuth/OIDC validation), bound peer-controlled inputs, and add hooks for stream keep-alives, per-session notifications, and middleware.

Eight new `MCPGODEBUG` flags let you revert individual behavior changes, and seven flags from `v1.7.0` are removed as scheduled; see below.

## Hardening

HTTP clients no longer follow cross-origin or method-changing redirects unless the `http.Client` sets its own `CheckRedirect` ( `StreamableClientTransport`, `SSEClientTransport`, and OAuth requests). The stdio frame cap now holds across arbitrary read boundaries, `CommandTransport` gains `MaxLineLength`, `StreamableClientTransport` applies `DefaultMaxEventSize` when unset, and `ParseWWWAuthenticate` runs in linear time. On the client, the `prompts/list`, `resources/list`, `resources/templates/list`, and `resources/read` caches are capped at 512 entries each and no longer retain results with `ttlMs <= 0`.

- mcp: restrict HTTP client redirects to same origin to prevent cross-origin redirect by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1440](https://github.com/modelcontextprotocol/go-sdk/pull/1440))
- mcp: make the ioConn frame cap independent of read boundaries by [@Tangerg](https://github.com/Tangerg) ( [#1510](https://github.com/modelcontextprotocol/go-sdk/pull/1510))
- fix(mcp): default maxEventSize not used by [@yarolegovich](https://github.com/yarolegovich) ( [#1457](https://github.com/modelcontextprotocol/go-sdk/pull/1457))
- mcp: add MaxLineLength to CommandTransport by [@beatcracker](https://github.com/beatcracker) ( [#1333](https://github.com/modelcontextprotocol/go-sdk/pull/1333))
- oauthex: parse WWW-Authenticate in linear time by [@jyotir-aditya](https://github.com/jyotir-aditya) ( [#1456](https://github.com/modelcontextprotocol/go-sdk/pull/1456))
- mcp: cap the client caches and stop retaining uncacheable results by [@Assertive-xxh](https://github.com/Assertive-xxh) ( [#1527](https://github.com/modelcontextprotocol/go-sdk/pull/1527))
- mcp: reject unencoded non-ASCII characters in Mcp-Param headers by [@luiacuaniello](https://github.com/luiacuaniello) ( [#1521](https://github.com/modelcontextprotocol/go-sdk/pull/1521))
- mcp: restrict x-mcp-header annotations to properties reachable via properties keys alone by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1515](https://github.com/modelcontextprotocol/go-sdk/pull/1515))
- fix(mcp): disabled client capabilities exposing roots by [@yarolegovich](https://github.com/yarolegovich) ( [#1460](https://github.com/modelcontextprotocol/go-sdk/pull/1460))
- internal/util: match "localhost" case-insensitively in IsLoopback by [@akshita317](https://github.com/akshita317) ( [#1316](https://github.com/modelcontextprotocol/go-sdk/pull/1316))

## Streams, per-session notifications, and middleware APIs

`StreamableHTTPOptions.StreamKeepAlive` sends periodic SSE comments on idle POST response streams (30s by default; negative disables) so proxies do not drop `subscriptions/listen` or slow calls.

`ServerSession.NotifyToolListChanged`, `NotifyPromptListChanged`, `NotifyResourceListChanged`, and `NotifyResourceUpdated` notify a single `2026-07-28` session's open `subscriptions/listen` streams.

`StreamableHTTPOptions.OnRequestSummary`, `HasParams`, and `Request.GetID` ( `ClientRequest.ID` / `ServerRequest.ID`) expose request metadata to middleware and observability hooks.

`ClientSession.Discover`, `ParseURLElicitationRequiredError`, and `Annotations.SetPriority` / `HasPriority` (to serialize an explicit `0` priority).

- mcp: add StreamableHTTPOptions.StreamKeepAlive for periodic SSE comments on idle streams by [@yhxlele](https://github.com/yhxlele) ( [#1232](https://github.com/modelcontextprotocol/go-sdk/pull/1232))
- mcp: enable stream keep-alive for general POST requests by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1477](https://github.com/modelcontextprotocol/go-sdk/pull/1477))
- mcp: add per session list changed notifications by [@nahapetyan-serob](https://github.com/nahapetyan-serob) ( [#1511](https://github.com/modelcontextprotocol/go-sdk/pull/1511))
- mcp: add ServerSession.NotifyResourceUpdated by [@nahapetyan-serob](https://github.com/nahapetyan-serob) ( [#1524](https://github.com/modelcontextprotocol/go-sdk/pull/1524))
- mcp: expose streamable HTTP request summaries by [@CaliLuke](https://github.com/CaliLuke) ( [#1101](https://github.com/modelcontextprotocol/go-sdk/pull/1101))
- mcp: add HasParams so middleware can tell whether params are present by [@jmrplens](https://github.com/jmrplens) ( [#1269](https://github.com/modelcontextprotocol/go-sdk/pull/1269))
- mcp: expose the JSON-RPC request id to receiving middleware by [@xianshujun](https://github.com/xianshujun) ( [#1464](https://github.com/modelcontextprotocol/go-sdk/pull/1464))
- mcp: export cs.Discover for server/discover by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1428](https://github.com/modelcontextprotocol/go-sdk/pull/1428))
- mcp: add ParseURLElicitationRequiredError by [@QuentinBisson](https://github.com/QuentinBisson) ( [#1495](https://github.com/modelcontextprotocol/go-sdk/pull/1495))
- mcp: add explicit priority handling to Annotations to support serializing a value of zero by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1320](https://github.com/modelcontextprotocol/go-sdk/pull/1320))

## Behavior changes guarded by MCPGODEBUG

The new flags below revert the corresponding change (except `demotesessionlifecyclelog`, which is opt-in). All will be removed in **v1.11.0**; see [docs/mcpgodebug.md](https://github.com/modelcontextprotocol/go-sdk/blob/main/docs/mcpgodebug.md) for details.

- **`structuredcontentfloat64=1`** — decode numbers in `CallToolResult.StructuredContent` as `float64` instead of `json.Number` ( [#1239](https://github.com/modelcontextprotocol/go-sdk/pull/1239)).
- **`disablepromptargsvalidation=1`** — call the prompt handler even when a required argument is missing instead of returning `-32602` ( [#1297](https://github.com/modelcontextprotocol/go-sdk/pull/1297)).
- **`allowmissingclientparams=1`** — accept `elicitation/create`, `notifications/elicitation/complete`, and `notifications/resources/updated` with missing or `null` params ( [#1315](https://github.com/modelcontextprotocol/go-sdk/pull/1315)).
- **`nopreinitinvalidrequest=1`** — refuse pre- `initialize` requests on legacy sessions with code `0` instead of `-32600` ( [#1393](https://github.com/modelcontextprotocol/go-sdk/pull/1393)).
- **`nointernalerrorcode=1`** — send handler errors carrying no code with code `0` instead of `-32603` ( [#1407](https://github.com/modelcontextprotocol/go-sdk/pull/1407)).
- **`fatalnewprotocolerrors=1`** — fail the streamable client connection when an independent `2026-07-28` request fails ( [#1353](https://github.com/modelcontextprotocol/go-sdk/pull/1353)).
- **`followallredirects=1`** — follow cross-origin and method-changing HTTP redirects ( [#1440](https://github.com/modelcontextprotocol/go-sdk/pull/1440)).
- **`demotesessionlifecyclelog=1`** _(opt-in)_ — emit per-session lifecycle logs at debug level instead of info ( [#1208](https://github.com/modelcontextprotocol/go-sdk/pull/1208)).

Options below were removed, according to plan:

- `customresnotfounderrcode`
- `hintomitempty`
- `allowsessionsinstateless`
- `nomethodnotfoundcodeinerror`
- `noprotocolerrorbody`
- `nowrapinvalidparams`
- `disablecompleteparamsvalidation`

The removal of `plaintextstatefulrejection` and `blockingcancelnotify`, added in v1.8.0, was postponed to **v1.10.0**.

## Other Changes to the SDK

Spec compliance, JSON numbers, and SEP-2243 headers:

- mcp: preserve structured content number precision by [@CaliLuke](https://github.com/CaliLuke) ( [#1239](https://github.com/modelcontextprotocol/go-sdk/pull/1239))
- mcp: preserve number precision during schema validation by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1462](https://github.com/modelcontextprotocol/go-sdk/pull/1462))
- fix: support exact JSON number decoding for large request IDs above 2^53 by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1401](https://github.com/modelcontextprotocol/go-sdk/pull/1401))
- mcp: preserve explicit null structured content across transport by [@Tangerg](https://github.com/Tangerg) ( [#1285](https://github.com/modelcontextprotocol/go-sdk/pull/1285))
- mcp: omit structured output from error results by [@Ilyuha888](https://github.com/Ilyuha888) ( [#1397](https://github.com/modelcontextprotocol/go-sdk/pull/1397))
- internal/json: decode in place instead of through a streaming Decoder by [@raveesh-me](https://github.com/raveesh-me) ( [#1454](https://github.com/modelcontextprotocol/go-sdk/pull/1454))
- mcp: reject prompts/get requests missing a required argument by [@po-et](https://github.com/po-et) ( [#1297](https://github.com/modelcontextprotocol/go-sdk/pull/1297))
- mcp: reject server messages missing required params on the client by [@fadiroot](https://github.com/fadiroot) ( [#1315](https://github.com/modelcontextprotocol/go-sdk/pull/1315))
- mcp: answer a request sent before initialize with Invalid Request by [@talhayme](https://github.com/talhayme) ( [#1393](https://github.com/modelcontextprotocol/go-sdk/pull/1393))
- mcp: refuse a call on a legacy session before initialize by [@jmrplens](https://github.com/jmrplens) ( [#1273](https://github.com/modelcontextprotocol/go-sdk/pull/1273))
- mcp: send handler errors that carry no code as Internal error by [@talhayme](https://github.com/talhayme) (\[ [#1407](https://github.com/modelcontextprotocol/go-sdk/pull/1407)\]( [https://github.com/modelc](https://github.com/modelc)...

[Read more](https://github.com/modelcontextprotocol/go-sdk/releases/tag/v1.9.0-pre.1)

## v1.8.0

_**This release is equivalent to v1.8.0-pre.2. Thank you to those who tested the pre-release.**_

In this release we introduce several fixes and improvements on top of [v1.7.0](https://github.com/modelcontextprotocol/go-sdk/releases/tag/v1.7.0). It adds no new protocol revision: the supported set is unchanged, and `2026-07-28` remains the newest version the SDK negotiates.

The bulk of the work is hardening the transports against resource exhaustion, closing session leaks, deadlocks and teardown hangs found by users running the new protocol at scale, and giving servers explicit control over which protocol versions they advertise.

Two behavior changes are guarded by new `MCPGODEBUG` flags; see the section below.

## Hardening against resource exhaustion

Every decoding path that buffers incoming input is now bounded. JSON payloads are rejected past 1000 levels of nesting, before the parser recurses. Both SSE readers cap the bytes buffered for a single event via `MaxEventSize` on `SSEClientTransport` and `StreamableClientTransport`, and the stdio transport caps a single JSON-RPC frame via `StdioTransport.MaxLineLength`.

On the OAuth side, dynamic client registration responses are bounded to 1 MB, and the discovery code now validates metadata documents rather than trusting them.

- internal/json: json nesting depth check by [@yarolegovich](https://github.com/yarolegovich) ( [#1200](https://github.com/modelcontextprotocol/go-sdk/pull/1200))
- mcp: add an sse event size cap by [@yarolegovich](https://github.com/yarolegovich) ( [#1205](https://github.com/modelcontextprotocol/go-sdk/pull/1205))
- mcp: add a max request body size of the old transport by [@yarolegovich](https://github.com/yarolegovich) ( [#1224](https://github.com/modelcontextprotocol/go-sdk/pull/1224))
- oauthex: bound dcr read to 1mb by [@yarolegovich](https://github.com/yarolegovich) ( [#1206](https://github.com/modelcontextprotocol/go-sdk/pull/1206))
- oauthex: oauth discovery checks by [@yarolegovich](https://github.com/yarolegovich) ( [#1220](https://github.com/modelcontextprotocol/go-sdk/pull/1220))

## Restricting the protocol versions a server supports

`ServerOptions.SupportedProtocolVersions` lets a server narrow the set of versions it advertises and negotiates. The list can only narrow, never widen; naming a version the SDK does not implement panics at construction.

Relatedly, a stateful streamable handler receiving a `2026-07-28` request now returns that same JSON-RPC error instead of a plain-text 400, so the client can renegotiate down instead of losing the connection.

- mcp: allow restricting the protocol versions a server supports by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1199](https://github.com/modelcontextprotocol/go-sdk/pull/1199))
- mcp: return json-rpc error on stateful server serving protocolVersion20260728 requests by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1143](https://github.com/modelcontextprotocol/go-sdk/pull/1143))
- mcp: limit SSE discover supportedVersions to SSE-defined revisions by [@arimu1](https://github.com/arimu1) ( [#1121](https://github.com/modelcontextprotocol/go-sdk/pull/1121))
- mcp: prefer the negotiated protocol version over the request context by [@gwyszynski-sa](https://github.com/gwyszynski-sa) ( [#1163](https://github.com/modelcontextprotocol/go-sdk/pull/1163))
- mcp: export ClientSessionOptions.ProtocolVersion by [@arimu1](https://github.com/arimu1) ( [#1127](https://github.com/modelcontextprotocol/go-sdk/pull/1127))

## Per-request cache control

`ServerOptions.SetCacheable` is a new hook that decides the `ttlMs` and `cacheScope` fields of every result carrying them: `server/discover`, the four list methods, and `resources/read`. It runs once per result, after the handler returns, with the values that handler produced, so it can set a policy globally while still letting an individual handler override it. Anything left unset falls back to the protocol default of `public`.

- mcp: allow per request Cacheable customization by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1203](https://github.com/modelcontextprotocol/go-sdk/pull/1203))

## Behavior changes guarded by MCPGODEBUG

Two new escape-hatch flags restore the previous behavior of the changes above. Both will be removed in **v1.9.0**.

- **`plaintextstatefulrejection=1`** — restore the plain-text `http.Error` 400 body a stateful `StreamableHTTPHandler` previously returned for a request carrying per-request metadata. The default is now a JSON-RPC `-32022 CodeUnsupportedProtocolVersion` error with an `UnsupportedProtocolVersionData` payload advertising the legacy versions the server supports. Introduced by [#1143](https://github.com/modelcontextprotocol/go-sdk/pull/1143).
- **`blockingcancelnotify=1`** — restore the previous behavior where a cancelled call waits synchronously for `notifications/cancelled` to be delivered (up to 5s) before returning, joining any delivery error into the caller's error. The default now retires the call immediately and sends the notification asynchronously. Introduced by [#1151](https://github.com/modelcontextprotocol/go-sdk/pull/1151).

Options below were removed, according to plan:

- `seterroroverwrite`
- `enableoriginverification`
- `disablecontenttypecheck`
- `disablelocalhostprotection`

## Other Changes to the SDK

- mcp: fix ListTools panic and null normalization on malformed tools by [@n0liu](https://github.com/n0liu) ( [#1120](https://github.com/modelcontextprotocol/go-sdk/pull/1120))
- mcp: avoid panicking when a resource handler returns nil by [@latent-9](https://github.com/latent-9) ( [#1176](https://github.com/modelcontextprotocol/go-sdk/pull/1176))
- mcp: prevent MemoryEventStore.After panic on index past the end by [@PratikDhanave](https://github.com/PratikDhanave) ( [#1132](https://github.com/modelcontextprotocol/go-sdk/pull/1132))
- internal/jsonrpc2: test WireError.Is and fix nil target panic by [@aha-jansen](https://github.com/aha-jansen) ( [#1079](https://github.com/modelcontextprotocol/go-sdk/pull/1079))
- jsonrpc2: wrap write error in server-closing error by [@Tethys0](https://github.com/Tethys0) ( [#1186](https://github.com/modelcontextprotocol/go-sdk/pull/1186))
- internal/jsonrpc2: plumb cancellation cause through request context by [@aha-jansen](https://github.com/aha-jansen) ( [#1103](https://github.com/modelcontextprotocol/go-sdk/pull/1103))
- mcp: preserve single-request batch responses by [@wmh123wmh1](https://github.com/wmh123wmh1) ( [#1214](https://github.com/modelcontextprotocol/go-sdk/pull/1214))
- mcp: don't mutate caller params on multi-round-trip retries by [@yhxlele](https://github.com/yhxlele) ( [#1145](https://github.com/modelcontextprotocol/go-sdk/pull/1145))
- mcp: do not check metatada on notifications by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1215](https://github.com/modelcontextprotocol/go-sdk/pull/1215))
- fix: only subscribe when server advertises capability by [@yarolegovich](https://github.com/yarolegovich) ( [#1221](https://github.com/modelcontextprotocol/go-sdk/pull/1221))
- mcp: tolerate 404 on subscriptions/listen in stateless mode by [@smlx](https://github.com/smlx) ( [#1193](https://github.com/modelcontextprotocol/go-sdk/pull/1193))
- mcp: keep request log levels scoped to each request by [@jstar0](https://github.com/jstar0) ( [#1168](https://github.com/modelcontextprotocol/go-sdk/pull/1168))
- mcp: add docs for tier 1 assessment by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1195](https://github.com/modelcontextprotocol/go-sdk/pull/1195))
- docs: make the protocol.md table of contents resolve by [@tonydzi](https://github.com/tonydzi) ( [#1196](https://github.com/modelcontextprotocol/go-sdk/pull/1196))
- docs: fix the streamable client snippet to use (\*Client).Connect by [@tonydzi](https://github.com/tonydzi) ( [#1142](https://github.com/modelcontextprotocol/go-sdk/pull/1142))
- docs: quick start `go get` leaves the module unbuildable by [@tonydzi](https://github.com/tonydzi) ( [#1148](https://github.com/modelcontextprotocol/go-sdk/pull/1148))
- docs: fix four dead links to the Multi Round-Trip Requests section by [@tonydzi](https://github.com/tonydzi) ( [#1159](https://github.com/modelcontextprotocol/go-sdk/pull/1159))
- mcp: fix typo in protocol version comment by [@latent-9](https://github.com/latent-9) ( [#1156](https://github.com/modelcontextprotocol/go-sdk/pull/1156))
- mcp: fix ListChanged doc comments on server capabilities by [@qhzhu](https://github.com/qhzhu) ( [#1219](https://github.com/modelcontextprotocol/go-sdk/pull/1219))
- mcp: add ServerSession.NotifyElicitationComplete by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1194](https://github.com/modelcontextprotocol/go-sdk/pull/1194))
- mcp: update conformance tests by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1231](https://github.com/modelcontextprotocol/go-sdk/pull/1231))
- Disable scheduled nightly runs on forks by [@IAmSurajBobade](https://github.com/IAmSurajBobade) ( [#1083](https://github.com/modelcontextprotocol/go-sdk/pull/1083))
- auth: add ScopeFilter hook to AuthorizationCodeHandlerConfig by [@toabctl](https://github.com/toabctl) ( [#1044](https://github.com/modelcontextprotocol/go-sdk/pull/1044))
- auth: validate unadvertised RFC 9207 iss instead of rejecting it by [@asjdf](https://github.com/asjdf) ( [#1187](https://github.com/modelcontextprotocol/go-sdk/pull/1187))
- mcp: prevent leaks of ServerSession on StatefulServer by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1137](https://github.com/modelcontextprotocol/go-sdk/pull/1137))
- mcp: avoid Client.Connect leaks by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1158](https://github.com/modelcontextprotocol/go-sdk/pull/1158))
- mcp: resolve deadlock on serverSession.Close() with subscriptionsListen call by [@guglielmo-san](https://github.com/guglielmo-san) (\[ [#1166](https://github.com/modelcontextprotocol/go-sdk/pull/1166)\]( [https://github.com/m](https://github.com/m)...

[Read more](https://github.com/modelcontextprotocol/go-sdk/releases/tag/v1.8.0)

## v1.8.0-pre.2

Pre-release

**This release does not introduce any significant change from the [v.1.8.0-pre.1](https://github.com/modelcontextprotocol/go-sdk/releases/tag/v1.8.0-pre.1) other than removing the legacy MCPGODEBUG variables that were planned to be removed for v1.8.0 version.**

In this release we introduce several fixes and improvements on top of [v1.7.0](https://github.com/modelcontextprotocol/go-sdk/releases/tag/v1.7.0). It adds no new protocol revision: the supported set is unchanged, and `2026-07-28` remains the newest version the SDK negotiates.

The bulk of the work is hardening the transports against resource exhaustion, closing session leaks, deadlocks and teardown hangs found by users running the new protocol at scale, and giving servers explicit control over which protocol versions they advertise.

Two behavior changes are guarded by new `MCPGODEBUG` flags; see the section below.

## Hardening against resource exhaustion

Every decoding path that buffers incoming input is now bounded. JSON payloads are rejected past 1000 levels of nesting, before the parser recurses. Both SSE readers cap the bytes buffered for a single event via `MaxEventSize` on `SSEClientTransport` and `StreamableClientTransport`, and the stdio transport caps a single JSON-RPC frame via `StdioTransport.MaxLineLength`.

On the OAuth side, dynamic client registration responses are bounded to 1 MB, and the discovery code now validates metadata documents rather than trusting them.

- internal/json: json nesting depth check by [@yarolegovich](https://github.com/yarolegovich) ( [#1200](https://github.com/modelcontextprotocol/go-sdk/pull/1200))
- mcp: add an sse event size cap by [@yarolegovich](https://github.com/yarolegovich) ( [#1205](https://github.com/modelcontextprotocol/go-sdk/pull/1205))
- mcp: add a max request body size of the old transport by [@yarolegovich](https://github.com/yarolegovich) ( [#1224](https://github.com/modelcontextprotocol/go-sdk/pull/1224))
- oauthex: bound dcr read to 1mb by [@yarolegovich](https://github.com/yarolegovich) ( [#1206](https://github.com/modelcontextprotocol/go-sdk/pull/1206))
- oauthex: oauth discovery checks by [@yarolegovich](https://github.com/yarolegovich) ( [#1220](https://github.com/modelcontextprotocol/go-sdk/pull/1220))

## Restricting the protocol versions a server supports

`ServerOptions.SupportedProtocolVersions` lets a server narrow the set of versions it advertises and negotiates. The list can only narrow, never widen; naming a version the SDK does not implement panics at construction.

Relatedly, a stateful streamable handler receiving a `2026-07-28` request now returns that same JSON-RPC error instead of a plain-text 400, so the client can renegotiate down instead of losing the connection.

- mcp: allow restricting the protocol versions a server supports by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1199](https://github.com/modelcontextprotocol/go-sdk/pull/1199))
- mcp: return json-rpc error on stateful server serving protocolVersion20260728 requests by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1143](https://github.com/modelcontextprotocol/go-sdk/pull/1143))
- mcp: limit SSE discover supportedVersions to SSE-defined revisions by [@arimu1](https://github.com/arimu1) ( [#1121](https://github.com/modelcontextprotocol/go-sdk/pull/1121))
- mcp: prefer the negotiated protocol version over the request context by [@gwyszynski-sa](https://github.com/gwyszynski-sa) ( [#1163](https://github.com/modelcontextprotocol/go-sdk/pull/1163))
- mcp: export ClientSessionOptions.ProtocolVersion by [@arimu1](https://github.com/arimu1) ( [#1127](https://github.com/modelcontextprotocol/go-sdk/pull/1127))

## Per-request cache control

`ServerOptions.SetCacheable` is a new hook that decides the `ttlMs` and `cacheScope` fields of every result carrying them: `server/discover`, the four list methods, and `resources/read`. It runs once per result, after the handler returns, with the values that handler produced, so it can set a policy globally while still letting an individual handler override it. Anything left unset falls back to the protocol default of `public`.

- mcp: allow per request Cacheable customization by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1203](https://github.com/modelcontextprotocol/go-sdk/pull/1203))

## Behavior changes guarded by MCPGODEBUG

Two new escape-hatch flags restore the previous behavior of the changes above. Both will be removed in **v1.9.0**.

- **`plaintextstatefulrejection=1`** — restore the plain-text `http.Error` 400 body a stateful `StreamableHTTPHandler` previously returned for a request carrying per-request metadata. The default is now a JSON-RPC `-32022 CodeUnsupportedProtocolVersion` error with an `UnsupportedProtocolVersionData` payload advertising the legacy versions the server supports. Introduced by [#1143](https://github.com/modelcontextprotocol/go-sdk/pull/1143).
- **`blockingcancelnotify=1`** — restore the previous behavior where a cancelled call waits synchronously for `notifications/cancelled` to be delivered (up to 5s) before returning, joining any delivery error into the caller's error. The default now retires the call immediately and sends the notification asynchronously. Introduced by [#1151](https://github.com/modelcontextprotocol/go-sdk/pull/1151).

Options below were removed, according to plan:

- `seterroroverwrite`
- `enableoriginverification`
- `disablecontenttypecheck`
- `disablelocalhostprotection`

## Other Changes to the SDK

- mcp: fix ListTools panic and null normalization on malformed tools by [@n0liu](https://github.com/n0liu) ( [#1120](https://github.com/modelcontextprotocol/go-sdk/pull/1120))
- mcp: avoid panicking when a resource handler returns nil by [@latent-9](https://github.com/latent-9) ( [#1176](https://github.com/modelcontextprotocol/go-sdk/pull/1176))
- mcp: prevent MemoryEventStore.After panic on index past the end by [@PratikDhanave](https://github.com/PratikDhanave) ( [#1132](https://github.com/modelcontextprotocol/go-sdk/pull/1132))
- internal/jsonrpc2: test WireError.Is and fix nil target panic by [@aha-jansen](https://github.com/aha-jansen) ( [#1079](https://github.com/modelcontextprotocol/go-sdk/pull/1079))
- jsonrpc2: wrap write error in server-closing error by [@Tethys0](https://github.com/Tethys0) ( [#1186](https://github.com/modelcontextprotocol/go-sdk/pull/1186))
- internal/jsonrpc2: plumb cancellation cause through request context by [@aha-jansen](https://github.com/aha-jansen) ( [#1103](https://github.com/modelcontextprotocol/go-sdk/pull/1103))
- mcp: preserve single-request batch responses by [@wmh123wmh1](https://github.com/wmh123wmh1) ( [#1214](https://github.com/modelcontextprotocol/go-sdk/pull/1214))
- mcp: don't mutate caller params on multi-round-trip retries by [@yhxlele](https://github.com/yhxlele) ( [#1145](https://github.com/modelcontextprotocol/go-sdk/pull/1145))
- mcp: do not check metatada on notifications by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1215](https://github.com/modelcontextprotocol/go-sdk/pull/1215))
- fix: only subscribe when server advertises capability by [@yarolegovich](https://github.com/yarolegovich) ( [#1221](https://github.com/modelcontextprotocol/go-sdk/pull/1221))
- mcp: tolerate 404 on subscriptions/listen in stateless mode by [@smlx](https://github.com/smlx) ( [#1193](https://github.com/modelcontextprotocol/go-sdk/pull/1193))
- mcp: keep request log levels scoped to each request by [@jstar0](https://github.com/jstar0) ( [#1168](https://github.com/modelcontextprotocol/go-sdk/pull/1168))
- mcp: add docs for tier 1 assessment by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1195](https://github.com/modelcontextprotocol/go-sdk/pull/1195))
- docs: make the protocol.md table of contents resolve by [@tonydzi](https://github.com/tonydzi) ( [#1196](https://github.com/modelcontextprotocol/go-sdk/pull/1196))
- docs: fix the streamable client snippet to use (\*Client).Connect by [@tonydzi](https://github.com/tonydzi) ( [#1142](https://github.com/modelcontextprotocol/go-sdk/pull/1142))
- docs: quick start `go get` leaves the module unbuildable by [@tonydzi](https://github.com/tonydzi) ( [#1148](https://github.com/modelcontextprotocol/go-sdk/pull/1148))
- docs: fix four dead links to the Multi Round-Trip Requests section by [@tonydzi](https://github.com/tonydzi) ( [#1159](https://github.com/modelcontextprotocol/go-sdk/pull/1159))
- mcp: fix typo in protocol version comment by [@latent-9](https://github.com/latent-9) ( [#1156](https://github.com/modelcontextprotocol/go-sdk/pull/1156))
- mcp: fix ListChanged doc comments on server capabilities by [@qhzhu](https://github.com/qhzhu) ( [#1219](https://github.com/modelcontextprotocol/go-sdk/pull/1219))
- mcp: add ServerSession.NotifyElicitationComplete by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1194](https://github.com/modelcontextprotocol/go-sdk/pull/1194))
- mcp: update conformance tests by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1231](https://github.com/modelcontextprotocol/go-sdk/pull/1231))
- Disable scheduled nightly runs on forks by [@IAmSurajBobade](https://github.com/IAmSurajBobade) ( [#1083](https://github.com/modelcontextprotocol/go-sdk/pull/1083))
- auth: add ScopeFilter hook to AuthorizationCodeHandlerConfig by [@toabctl](https://github.com/toabctl) ( [#1044](https://github.com/modelcontextprotocol/go-sdk/pull/1044))
- auth: validate unadvertised RFC 9207 iss instead of rejecting it by [@asjdf](https://github.com/asjdf) ( [#1187](https://github.com/modelcontextprotocol/go-sdk/pull/1187))
- mcp: prevent leaks of ServerSession on StatefulServer by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1137](https://github.com/modelcontextprotocol/go-sdk/pull/1137))
- mcp: avoid Client.Connect leaks by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1158](https://github.com/modelcontextprotocol/go-sdk/pull/1158)...

[Read more](https://github.com/modelcontextprotocol/go-sdk/releases/tag/v1.8.0-pre.2)

## v1.8.0-pre.1

Pre-release

In this release we introduce several fixes and improvements on top of [v1.7.0](https://github.com/modelcontextprotocol/go-sdk/releases/tag/v1.7.0). It adds no new protocol revision: the supported set is unchanged, and `2026-07-28` remains the newest version the SDK negotiates.

The bulk of the work is hardening the transports against resource exhaustion, closing session leaks, deadlocks and teardown hangs found by users running the new protocol at scale, and giving servers explicit control over which protocol versions they advertise.

Two behavior changes are guarded by new `MCPGODEBUG` flags; see the section below.

## Hardening against resource exhaustion

Every decoding path that buffers incoming input is now bounded. JSON payloads are rejected past 1000 levels of nesting, before the parser recurses. Both SSE readers cap the bytes buffered for a single event via `MaxEventSize` on `SSEClientTransport` and `StreamableClientTransport`, and the stdio transport caps a single JSON-RPC frame via `StdioTransport.MaxLineLength`.

On the OAuth side, dynamic client registration responses are bounded to 1 MB, and the discovery code now validates metadata documents rather than trusting them.

- internal/json: json nesting depth check by [@yarolegovich](https://github.com/yarolegovich) ( [#1200](https://github.com/modelcontextprotocol/go-sdk/pull/1200))
- mcp: add an sse event size cap by [@yarolegovich](https://github.com/yarolegovich) ( [#1205](https://github.com/modelcontextprotocol/go-sdk/pull/1205))
- mcp: add a max request body size of the old transport by [@yarolegovich](https://github.com/yarolegovich) ( [#1224](https://github.com/modelcontextprotocol/go-sdk/pull/1224))
- oauthex: bound dcr read to 1mb by [@yarolegovich](https://github.com/yarolegovich) ( [#1206](https://github.com/modelcontextprotocol/go-sdk/pull/1206))
- oauthex: oauth discovery checks by [@yarolegovich](https://github.com/yarolegovich) ( [#1220](https://github.com/modelcontextprotocol/go-sdk/pull/1220))

## Restricting the protocol versions a server supports

`ServerOptions.SupportedProtocolVersions` lets a server narrow the set of versions it advertises and negotiates. The list can only narrow, never widen; naming a version the SDK does not implement panics at construction.

Relatedly, a stateful streamable handler receiving a `2026-07-28` request now returns that same JSON-RPC error instead of a plain-text 400, so the client can renegotiate down instead of losing the connection.

- mcp: allow restricting the protocol versions a server supports by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1199](https://github.com/modelcontextprotocol/go-sdk/pull/1199))
- mcp: return json-rpc error on stateful server serving protocolVersion20260728 requests by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1143](https://github.com/modelcontextprotocol/go-sdk/pull/1143))
- mcp: limit SSE discover supportedVersions to SSE-defined revisions by [@arimu1](https://github.com/arimu1) ( [#1121](https://github.com/modelcontextprotocol/go-sdk/pull/1121))
- mcp: prefer the negotiated protocol version over the request context by [@gwyszynski-sa](https://github.com/gwyszynski-sa) ( [#1163](https://github.com/modelcontextprotocol/go-sdk/pull/1163))
- mcp: export ClientSessionOptions.ProtocolVersion by [@arimu1](https://github.com/arimu1) ( [#1127](https://github.com/modelcontextprotocol/go-sdk/pull/1127))

## Per-request cache control

`ServerOptions.SetCacheable` is a new hook that decides the `ttlMs` and `cacheScope` fields of every result carrying them: `server/discover`, the four list methods, and `resources/read`. It runs once per result, after the handler returns, with the values that handler produced, so it can set a policy globally while still letting an individual handler override it. Anything left unset falls back to the protocol default of `public`.

- mcp: allow per request Cacheable customization by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1203](https://github.com/modelcontextprotocol/go-sdk/pull/1203))

## Behavior changes guarded by MCPGODEBUG

Two new escape-hatch flags restore the previous behavior of the changes above. Both will be removed in **v1.9.0**.

- **`plaintextstatefulrejection=1`** — restore the plain-text `http.Error` 400 body a stateful `StreamableHTTPHandler` previously returned for a request carrying per-request metadata. The default is now a JSON-RPC `-32022 CodeUnsupportedProtocolVersion` error with an `UnsupportedProtocolVersionData` payload advertising the legacy versions the server supports. Introduced by [#1143](https://github.com/modelcontextprotocol/go-sdk/pull/1143).
- **`blockingcancelnotify=1`** — restore the previous behavior where a cancelled call waits synchronously for `notifications/cancelled` to be delivered (up to 5s) before returning, joining any delivery error into the caller's error. The default now retires the call immediately and sends the notification asynchronously. Introduced by [#1151](https://github.com/modelcontextprotocol/go-sdk/pull/1151).

The existing **`noprotocolerrorbody=1`** flag also now covers connection teardown: setting it restores both the old non-decoding of JSON-RPC error bodies on non-2xx responses _and_ the old behavior where a non-transient error permanently fails the connection. Introduced by [#1118](https://github.com/modelcontextprotocol/go-sdk/pull/1118).

## Other Changes to the SDK

- mcp: fix ListTools panic and null normalization on malformed tools by [@n0liu](https://github.com/n0liu) ( [#1120](https://github.com/modelcontextprotocol/go-sdk/pull/1120))
- mcp: avoid panicking when a resource handler returns nil by [@latent-9](https://github.com/latent-9) ( [#1176](https://github.com/modelcontextprotocol/go-sdk/pull/1176))
- mcp: prevent MemoryEventStore.After panic on index past the end by [@PratikDhanave](https://github.com/PratikDhanave) ( [#1132](https://github.com/modelcontextprotocol/go-sdk/pull/1132))
- internal/jsonrpc2: test WireError.Is and fix nil target panic by [@aha-jansen](https://github.com/aha-jansen) ( [#1079](https://github.com/modelcontextprotocol/go-sdk/pull/1079))
- jsonrpc2: wrap write error in server-closing error by [@Tethys0](https://github.com/Tethys0) ( [#1186](https://github.com/modelcontextprotocol/go-sdk/pull/1186))
- internal/jsonrpc2: plumb cancellation cause through request context by [@aha-jansen](https://github.com/aha-jansen) ( [#1103](https://github.com/modelcontextprotocol/go-sdk/pull/1103))
- mcp: preserve single-request batch responses by [@wmh123wmh1](https://github.com/wmh123wmh1) ( [#1214](https://github.com/modelcontextprotocol/go-sdk/pull/1214))
- mcp: don't mutate caller params on multi-round-trip retries by [@yhxlele](https://github.com/yhxlele) ( [#1145](https://github.com/modelcontextprotocol/go-sdk/pull/1145))
- mcp: do not check metatada on notifications by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1215](https://github.com/modelcontextprotocol/go-sdk/pull/1215))
- fix: only subscribe when server advertises capability by [@yarolegovich](https://github.com/yarolegovich) ( [#1221](https://github.com/modelcontextprotocol/go-sdk/pull/1221))
- mcp: tolerate 404 on subscriptions/listen in stateless mode by [@smlx](https://github.com/smlx) ( [#1193](https://github.com/modelcontextprotocol/go-sdk/pull/1193))
- mcp: keep request log levels scoped to each request by [@jstar0](https://github.com/jstar0) ( [#1168](https://github.com/modelcontextprotocol/go-sdk/pull/1168))
- mcp: add docs for tier 1 assessment by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1195](https://github.com/modelcontextprotocol/go-sdk/pull/1195))
- docs: make the protocol.md table of contents resolve by [@tonydzi](https://github.com/tonydzi) ( [#1196](https://github.com/modelcontextprotocol/go-sdk/pull/1196))
- docs: fix the streamable client snippet to use (\*Client).Connect by [@tonydzi](https://github.com/tonydzi) ( [#1142](https://github.com/modelcontextprotocol/go-sdk/pull/1142))
- docs: quick start `go get` leaves the module unbuildable by [@tonydzi](https://github.com/tonydzi) ( [#1148](https://github.com/modelcontextprotocol/go-sdk/pull/1148))
- docs: fix four dead links to the Multi Round-Trip Requests section by [@tonydzi](https://github.com/tonydzi) ( [#1159](https://github.com/modelcontextprotocol/go-sdk/pull/1159))
- mcp: fix typo in protocol version comment by [@latent-9](https://github.com/latent-9) ( [#1156](https://github.com/modelcontextprotocol/go-sdk/pull/1156))
- mcp: fix ListChanged doc comments on server capabilities by [@qhzhu](https://github.com/qhzhu) ( [#1219](https://github.com/modelcontextprotocol/go-sdk/pull/1219))
- mcp: add ServerSession.NotifyElicitationComplete by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1194](https://github.com/modelcontextprotocol/go-sdk/pull/1194))
- mcp: update conformance tests by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1231](https://github.com/modelcontextprotocol/go-sdk/pull/1231))
- Disable scheduled nightly runs on forks by [@IAmSurajBobade](https://github.com/IAmSurajBobade) ( [#1083](https://github.com/modelcontextprotocol/go-sdk/pull/1083))
- auth: add ScopeFilter hook to AuthorizationCodeHandlerConfig by [@toabctl](https://github.com/toabctl) ( [#1044](https://github.com/modelcontextprotocol/go-sdk/pull/1044))
- auth: validate unadvertised RFC 9207 iss instead of rejecting it by [@asjdf](https://github.com/asjdf) ( [#1187](https://github.com/modelcontextprotocol/go-sdk/pull/1187))
- mcp: prevent leaks of ServerSession on StatefulServer by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1137](https://github.com/modelcontextprotocol/go-sdk/pull/1137))
- mcp: avoid Client.Connect leaks by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1158](https://github.com/modelcontextprotocol/go-sdk/pull/1158))
- mcp: resolve deadlock on serverSession.Close() with subscriptionsListen call by \[@...

[Read more](https://github.com/modelcontextprotocol/go-sdk/releases/tag/v1.8.0-pre.1)

## v1.7.0

This release brings full support for protocol version **`2026-07-28`**.

The wire protocol is largely rewritten: a stateless model with per-request `_meta`, a new `server/discover` RPC replacing the `initialize` handshake, multi-round-trip requests (MRTR) replacing server-initiated calls, a unified `subscriptions/listen` stream replacing free-floating change notifications, standardised HTTP headers, and the formal deprecation of the roots, sampling, and logging features.

The streamable HTTP transport accepts requests at protocol version `2026-07-28` only when `StreamableHTTPOptions.Stateless = true`. If you want to expose the new protocol over HTTP, set `Stateless = true`; if you want to keep stateful sessions, your clients will negotiate down to `2025-11-25`.

Backward compatibility with `2025-11-25` and earlier is preserved on every endpoint. The SDK negotiates the highest mutually-supported version at connect time. The new protocol is enabled by default for new clients; existing legacy clients and servers continue to work unchanged.

This release consolidates everything shipped in `v1.7.0-pre.1`, `v1.7.0-pre.2`, and `v1.7.0-pre.3`. Thank you to everyone who exercised the pre-releases and filed feedback.

`v1.7.0-pre.3` is already [successfully used](https://github.blog/changelog/2026-07-23-github-mcp-server-supports-the-next-mcp-specification/) by GitHub, serving more than half a million users.

## Make MCP Stateless ( [SEP-2575](https://github.com/modelcontextprotocol/modelcontextprotocol/pull/2575)) & Sessionless ( [SEP-2567](https://modelcontextprotocol.io/seps/2567-sessionless-mcp))

The `initialize`/ `notifications/initialized` handshake is removed in `2026-07-28`. Each request now carries `_meta.io.modelcontextprotocol/{protocolVersion,clientInfo,clientCapabilities}` so the server can validate the peer without state. A new `server/discover` RPC lets clients learn the server's supported versions and capabilities up front; the SDK falls back to legacy `initialize` if discover fails. Resumability ( `Last-Event-ID`, standalone GET) is removed; `ping`, `logging/setLevel`, `resources/subscribe`, and `resources/unsubscribe` are also removed on this revision and rejected with `MethodNotFound`.

- mcp: Implement support for SEP-2575 on client side by [@guglielmo-san](https://github.com/guglielmo-san) ( [#975](https://github.com/modelcontextprotocol/go-sdk/pull/975))
- mcp: Implement server-side support for discover method (SEP-2575) by [@guglielmo-san](https://github.com/guglielmo-san) ( [#987](https://github.com/modelcontextprotocol/go-sdk/pull/987))
- mcp: Implement stateless server (SEP-2575) by [@guglielmo-san](https://github.com/guglielmo-san) ( [#965](https://github.com/modelcontextprotocol/go-sdk/pull/965))
- mcp: add support for logging level (SEP-2575) by [@guglielmo-san](https://github.com/guglielmo-san) ( [#997](https://github.com/modelcontextprotocol/go-sdk/pull/997))
- mcp: Remove resumability and introduce `MissingRequiredClientCapability` error data by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1005](https://github.com/modelcontextprotocol/go-sdk/pull/1005))
- mcp: remove session header handling in stateless mode by [@maciej-kisiel](https://github.com/maciej-kisiel) ( [#952](https://github.com/modelcontextprotocol/go-sdk/pull/952))
- mcp: do not call DELETE for sessionless & doc adjustments by [@maciej-kisiel](https://github.com/maciej-kisiel) ( [#960](https://github.com/modelcontextprotocol/go-sdk/pull/960))
- mcp: Implement retry on advised supportedVersions in `UnsupportedProtocolVersion` error by [@guglielmo-san](https://github.com/guglielmo-san) ( [#989](https://github.com/modelcontextprotocol/go-sdk/pull/989))
- mcp: Enable legacy initialize fallback on any error by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1014](https://github.com/modelcontextprotocol/go-sdk/pull/1014))

## Subscriptions listen ( [SEP-2575](https://github.com/modelcontextprotocol/modelcontextprotocol/pull/2575))

The legacy `tools/list_changed`, `prompts/list_changed`, `resources/list_changed`, and `resources/updated` notifications are replaced by a single long-lived `subscriptions/listen` request whose response stream multiplexes every change notification the client opted into, each tagged with `io.modelcontextprotocol/subscriptionId`. The SDK opens this stream automatically on `Client.Connect` when the corresponding list-changed handler is set; servers route notifications only to subscribed sessions.

- mcp: Implement `subscriptions/listen` rpc (SEP-2575) by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1007](https://github.com/modelcontextprotocol/go-sdk/pull/1007))
- mcp: refactor notification of subscribed sessions by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1018](https://github.com/modelcontextprotocol/go-sdk/pull/1018))

## Multi Round-Trip Requests ( [SEP-2322](https://github.com/modelcontextprotocol/modelcontextprotocol/pull/2322))

Server-to-client requests for elicitation, sampling, and roots are no longer issued as fresh JSON-RPC requests. Instead a tool/prompt/resource handler returns an `InputRequiredResult` whose `inputRequests` field carries the requests; the client fulfils each and retries the original call with `inputResponses` populated. The SDK ships client- and server-side middleware that handles this transparently in both directions, including a server-side compatibility shim that lets MRTR handlers also work against legacy clients.

- feat: multi-round-trip request implementation (SEP-2322) by [@yarolegovich](https://github.com/yarolegovich) ( [#950](https://github.com/modelcontextprotocol/go-sdk/pull/950))

## Cacheable list results ( [SEP-2549](https://github.com/modelcontextprotocol/modelcontextprotocol/pull/2549))

`tools/list`, `prompts/list`, `resources/list`, `resources/templates/list`, `resources/read`, and `server/discover` results now carry `ttlMs` and `cacheScope` fields. Clients honour them as freshness hints to reduce polling; shared intermediaries use `cacheScope` to decide whether responses may be cached.

- mcp: add ttl for list results (SEP-2549) by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1008](https://github.com/modelcontextprotocol/go-sdk/pull/1008))
- mcp: add Cacheable fields to `DiscoverResult` by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1022](https://github.com/modelcontextprotocol/go-sdk/pull/1022))

## HTTP standardization ( [SEP-2243](https://github.com/modelcontextprotocol/modelcontextprotocol/pull/2243))

The streamable HTTP transport now mirrors selected fields from the JSON-RPC body into HTTP headers ( `Mcp-Method`, `Mcp-Name`, `Mcp-Protocol-Version`, `Mcp-Param-*`) so network intermediaries can route and observe MCP traffic without deep packet inspection. Tools can declare per-parameter passthrough via `x-mcp-header` annotations on their input schema. Body↔header mismatches return `-32020 HeaderMismatch`.

- mcp: HTTP Header Standardization for `x-mcp-header` by [@guglielmo-san](https://github.com/guglielmo-san) ( [#915](https://github.com/modelcontextprotocol/go-sdk/pull/915))
- mcp: fix http-standardization (SEP-2243) by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1010](https://github.com/modelcontextprotocol/go-sdk/pull/1010))

## Deprecation of roots, sampling, and logging ( [SEP-2577](https://github.com/modelcontextprotocol/modelcontextprotocol/pull/2577))

Roots, sampling, and logging are formally deprecated on the `2026-07-28` revision. The SDK continues to expose the corresponding Go types for backward compatibility with older peers, but new servers should not rely on them.

- mcp: Deprecate roots, sampling and logging (SEP-2577) by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1017](https://github.com/modelcontextprotocol/go-sdk/pull/1017))

## Behavior changes guarded by MCPGODEBUG

Seven escape-hatch flags are added in this release to restore behavior that changed as part of spec-compliance fixes. All will be removed in **v1.9.0**.

- **`customresnotfounderrcode=1`** — restore the old `-32002` code for `ResourceNotFoundError`.
- **`hintomitempty=1`** — restore `omitempty` on `ToolAnnotations.ReadOnlyHint` and `IdempotentHint`. The default now always serializes these fields because the Go types are bare `bool` (not `*bool`), so omitting `false` made it indistinguishable from "unset".
- **`allowsessionsinstateless=1`** — restore session-id handling on stateless streamable HTTP servers (read/write `Mcp-Session-Id`, accept `DELETE`). The default behavior is now what the spec requires: stateless servers ignore session IDs entirely and return `405 Method Not Allowed` for `DELETE`.
- **`nomethodnotfoundcodeinerror=1`** — restore the previous STDIO behavior where the JSON-RPC `MethodNotFound` ( `-32601`) code is omitted from the error response for unhandled methods. The default now includes the code.
- **`noprotocolerrorbody=1`** — restore the previous streamable HTTP client behavior of not decoding the JSON-RPC error body of a non-2xx HTTP response. The default now surfaces the underlying JSON-RPC error.
- **`nowrapinvalidparams=1`** — restore the previous behavior of returning raw `unmarshalParams` errors from receiving handlers instead of wrapping them as a JSON-RPC `-32602 Invalid params` error. Introduced by [#1087](https://github.com/modelcontextprotocol/go-sdk/pull/1087).
- **`disablecompleteparamsvalidation=1`** — restore the previous behavior of accepting `completion/complete` responses without validating the presence of the `completion` params object. Introduced by [#1080](https://github.com/modelcontextprotocol/go-sdk/pull/1080).

## Other Changes to the SDK

Streamable HTTP transport:

- mcp: allow opt-in to cancel handler ctx on aborted POST by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1099](https://github.com/modelcontextprotocol/go-sdk/pull/1099))
- mcp: enforce body size limit in Streamable ...

[Read more](https://github.com/modelcontextprotocol/go-sdk/releases/tag/v1.7.0)

## v1.7.0-pre.3

Pre-release

This is a follow-up pre-release on top of [v1.7.0-pre.2](https://github.com/modelcontextprotocol/go-sdk/releases/tag/v1.7.0-pre.2), still targeting protocol version **`2026-07-28`**. It rounds out the previous pre-release with additional spec-compliance fixes, small ergonomic improvements to the streamable HTTP transport, and OAuth session persistence support.

## Streamable HTTP request cancellation

The streamable HTTP transport now exposes an opt-in `StreamableHTTPOptions.PropagateRequestCancellation` flag. When enabled, aborting an in-flight POST cancels the handler context on stateless servers using the `2026-07-28` protocol, so long-running tool handlers can stop paying for orphaned work when the client goes away. Existing behavior is unchanged by default.

- mcp: allow opt-in to cancel handler ctx on aborted POST by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1099](https://github.com/modelcontextprotocol/go-sdk/pull/1099))

## OAuth session persistence

Adds `NewTokenSource` and `InitialTokenSource` fields to `AuthorizationCodeHandlerConfig`. Together they let applications persist OAuth2 sessions across restarts by intercepting token refreshes and seeding the handler with a previously saved token source. A package example demonstrates the persistence pattern.

- auth: support OAuth2 session persistence by [@smlx](https://github.com/smlx) ( [#1058](https://github.com/modelcontextprotocol/go-sdk/pull/1058))

## Spec compliance fixes

Continued alignment with the spec adjustments for the `2026-07-28` protocol.

- mcp: update return meta in `DiscoverResult` (SEP-2575) by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1097](https://github.com/modelcontextprotocol/go-sdk/pull/1097))
- mcp: add return type to `subscriptions/listen` by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1088](https://github.com/modelcontextprotocol/go-sdk/pull/1088))
- mcp: reject calls to `server/discover` for `<2026-07-28` requests by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1084](https://github.com/modelcontextprotocol/go-sdk/pull/1084))
- mcp: include `resultType` on new-protocol responses by [@ychampion](https://github.com/ychampion) ( [#1060](https://github.com/modelcontextprotocol/go-sdk/pull/1060))
- mcp: infer elicit mode from `ElicitParams` by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1078](https://github.com/modelcontextprotocol/go-sdk/pull/1078))
- mcp: wrap `unmarshalParams` errors with a JSON-RPC error by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1087](https://github.com/modelcontextprotocol/go-sdk/pull/1087))
- mcp: add param validation for `CompleteResult` by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1080](https://github.com/modelcontextprotocol/go-sdk/pull/1080))
- mcp: do not `ApplyDefault` when `res.Content == nil` by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1069](https://github.com/modelcontextprotocol/go-sdk/pull/1069))

## Behavior changes guarded by MCPGODEBUG

Two new escape-hatch flags are added in this pre-release to restore the previous behavior of two spec-compliance fixes above.

- **`nowrapinvalidparams=1`** — restore the previous behavior of returning raw `unmarshalParams` errors from receiving handlers instead of wrapping them as a JSON-RPC `-32602 Invalid params` error. Introduced by [#1087](https://github.com/modelcontextprotocol/go-sdk/pull/1087).
- **`disablecompleteparamsvalidation=1`** — restore the previous behavior of accepting `completion/complete` responses without validating the presence of the `completion` params object. Introduced by [#1080](https://github.com/modelcontextprotocol/go-sdk/pull/1080).

## Other Changes to the SDK

- docs: update docs by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1089](https://github.com/modelcontextprotocol/go-sdk/pull/1089))
- docs: update `troubleshoot.md` to include `resultType` by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1081](https://github.com/modelcontextprotocol/go-sdk/pull/1081))
- ci: fix nightly runs by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1086](https://github.com/modelcontextprotocol/go-sdk/pull/1086))

## New Contributors

- [@ychampion](https://github.com/ychampion) made their first contribution in [#1060](https://github.com/modelcontextprotocol/go-sdk/pull/1060)

**Full Changelog**: [`v1.7.0-pre.2...v1.7.0-pre.3`](https://github.com/modelcontextprotocol/go-sdk/compare/v1.7.0-pre.2...v1.7.0-pre.3)

## v1.7.0-pre.2

Pre-release

## v1.7.0-pre.2

This is a follow-up pre-release on top of [v1.7.0-pre.1](https://github.com/modelcontextprotocol/go-sdk/releases/tag/v1.7.0-pre.1), still targeting protocol version **`2026-07-28`**. It rounds out the previous release with conformance-test coverage on both client and server, tightens spec compliance and introduces first-class support for custom JSON-RPC methods.

## Custom JSON-RPC methods

The SDK now supports registering non-standard JSON-RPC methods end-to-end. Servers can register handlers with `AddReceivingCustomMethod` and clients can invoke them via `AddSendingCustomMethod`.

- mcp: Allow registration of custom JSON-RPC methods by [@guglielmo-san](https://github.com/guglielmo-san) ( [#956](https://github.com/modelcontextprotocol/go-sdk/pull/956))

## Conformance tests

Both the client and server implementations are now exercised by the official MCP conformance test suite as part of CI.

- mcp: add integration for server conformance tests by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1054](https://github.com/modelcontextprotocol/go-sdk/pull/1054))
- mcp: add conformance tests on client by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1063](https://github.com/modelcontextprotocol/go-sdk/pull/1063))

## Protection agains OOM attacks

The streamable HTTP transport now enforces a configurable request body size limit to protect servers against OOM-style attacks from oversized payloads.

- mcp: enforce body size limit in Streamable connection by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1055](https://github.com/modelcontextprotocol/go-sdk/pull/1055))

## Spec compliance fixes

Several smaller fixes bring the implementation closer to the spec.

- mcp: do not exclude Notifications from carrying InitializeParams in Meta by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1049](https://github.com/modelcontextprotocol/go-sdk/pull/1049))
- mcp: cap negotiated protocolVersion in legacy initialize to `protocolVersion20251125` by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1051](https://github.com/modelcontextprotocol/go-sdk/pull/1051))
- mcp: make NotificationSubscriptions a mandatory field by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1050](https://github.com/modelcontextprotocol/go-sdk/pull/1050))
- fix: extra wrapper for input response map by [@yarolegovich](https://github.com/yarolegovich) ( [#1045](https://github.com/modelcontextprotocol/go-sdk/pull/1045))
- mcp: do not enforce TTL on cached tool by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1053](https://github.com/modelcontextprotocol/go-sdk/pull/1053))
- mcp: block server initiated requests (SEP-2322) by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1057](https://github.com/modelcontextprotocol/go-sdk/pull/1057))

**Full Changelog**: [`v1.7.0-pre.1...v1.7.0-pre.2`](https://github.com/modelcontextprotocol/go-sdk/compare/v1.7.0-pre.1...v1.7.0-pre.2)

## v1.7.0-pre.1

Pre-release

## v1.7.0 — MCP `2026-07-28`

This release brings full support for protocol version **`2026-07-28`** as of [https://github.com/modelcontextprotocol/modelcontextprotocol/tree/f817239f4d6b1efff2c4dfc2f7af85c985d73076](https://github.com/modelcontextprotocol/modelcontextprotocol/tree/f817239f4d6b1efff2c4dfc2f7af85c985d73076).

Any change introduced after this commit, may not be implemented in this release.

The wire protocol is largely rewritten: a stateless model with per-request `_meta`, a new `server/discover` RPC replacing the `initialize` handshake, multi-round-trip requests (MRTR) replacing server-initiated calls, a unified `subscriptions/listen` stream replacing free-floating change notifications, standardised HTTP headers, and the formal deprecation of the roots, sampling, and logging features.

The streamable HTTP transport accepts requests at protocol version `2026-07-28` only when `StreamableHTTPOptions.Stateless = true`. If you want to expose the new protocol over HTTP, set `Stateless = true`; if you want to keep stateful sessions, your clients will negotiate down to `2025-11-25`.

Backward compatibility with `2025-11-25` and earlier is preserved on every endpoint. The SDK negotiates the highest mutually-supported version at connect time. The new protocol is enabled by default for new clients; existing legacy clients and servers continue to work unchanged.

## Make MCP Stateless ( [SEP-2575](https://github.com/modelcontextprotocol/modelcontextprotocol/pull/2575)) & Sessionless ( [SEP-2567](https://modelcontextprotocol.io/seps/2567-sessionless-mcp))

The `initialize`/ `notifications/initialized` handshake is removed in `2026-07-28`. Each request now carries `_meta.io.modelcontextprotocol/{protocolVersion,clientInfo,clientCapabilities}` so the server can validate the peer without state. A new `server/discover` RPC lets clients learn the server's supported versions and capabilities up front; the SDK falls back to legacy `initialize` if discover fails. Resumability ( `Last-Event-ID`, standalone GET) is removed; `ping`, `logging/setLevel`, `resources/subscribe`, `resources/unsubscribe` are also removed on this revision and rejected with `MethodNotFound`.

- mcp: Implement support for SEP-2575 on client side by [@guglielmo-san](https://github.com/guglielmo-san) ( [#975](https://github.com/modelcontextprotocol/go-sdk/pull/975))
- mcp: Implement server-side support for discover method (SEP-2575) by [@guglielmo-san](https://github.com/guglielmo-san) ( [#987](https://github.com/modelcontextprotocol/go-sdk/pull/987))
- mcp: Implement stateless server (SEP-2275 — typo in PR title, actually SEP-2575) by [@guglielmo-san](https://github.com/guglielmo-san) ( [#965](https://github.com/modelcontextprotocol/go-sdk/pull/965))
- mcp: add support for logging level (SEP-2575) by [@guglielmo-san](https://github.com/guglielmo-san) ( [#997](https://github.com/modelcontextprotocol/go-sdk/pull/997))
- mcp: Remove resumability and introduce `MissingRequiredClientCapability` error data by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1005](https://github.com/modelcontextprotocol/go-sdk/pull/1005))
- mcp: remove session header handling in stateless mode by [@maciej-kisiel](https://github.com/maciej-kisiel) ( [#952](https://github.com/modelcontextprotocol/go-sdk/pull/952))
- mcp: do not call DELETE for sessionless & doc adjustments by [@maciej-kisiel](https://github.com/maciej-kisiel) ( [#960](https://github.com/modelcontextprotocol/go-sdk/pull/960))
- mcp: Implement retry on advised supportedVersions in `UnsupportedProtocolVersion` error by [@guglielmo-san](https://github.com/guglielmo-san) ( [#989](https://github.com/modelcontextprotocol/go-sdk/pull/989))
- mcp: Enable legacy initialize fallback on any error by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1014](https://github.com/modelcontextprotocol/go-sdk/pull/1014))

## Subscriptions listen ( [SEP-2575](https://github.com/modelcontextprotocol/modelcontextprotocol/pull/2575))

The legacy free-floating `notifications/tools/list_changed`, `prompts/list_changed`, `resources/list_changed`, and `resources/updated` notifications are replaced by a single long-lived `subscriptions/listen` request whose response stream multiplexes every change notification the client opted into, each tagged with `io.modelcontextprotocol/subscriptionId`. The SDK opens this stream automatically on `Client.Connect` when the corresponding list-changed handler is set; servers route notifications only to subscribed sessions.

- mcp: Implement `subscriptions/listen` rpc (SEP-2575) by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1007](https://github.com/modelcontextprotocol/go-sdk/pull/1007))
- mcp: refactor notification of subscribed sessions by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1018](https://github.com/modelcontextprotocol/go-sdk/pull/1018))

## Multi Round-Trip Requests ( [SEP-2322](https://github.com/modelcontextprotocol/modelcontextprotocol/pull/2322))

Server-to-client requests for elicitation, sampling, and roots are no longer issued as fresh JSON-RPC requests. Instead a tool/prompt/resource handler returns an `InputRequiredResult` whose `inputRequests` field carries the requests; the client fulfils each and retries the original call with `inputResponses` populated. The SDK ships client- and server-side middleware that handles this transparently in both directions, including a server-side compatibility shim that lets MRTR handlers also work against legacy clients.

- feat: multi-round-trip request implementation (SEP-2322) by [@yarolegovich](https://github.com/yarolegovich) ( [#950](https://github.com/modelcontextprotocol/go-sdk/pull/950))

## Cacheable list results ( [SEP-2549](https://github.com/modelcontextprotocol/modelcontextprotocol/pull/2549))

`tools/list`, `prompts/list`, `resources/list`, `resources/templates/list`, `resources/read`, and `server/discover` results now carry `ttlMs` and `cacheScope` fields. Clients honour them as freshness hints to reduce polling; shared intermediaries use `cacheScope` to decide whether responses may be cached.

- mcp: add ttl for list results (SEP-2549) by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1008](https://github.com/modelcontextprotocol/go-sdk/pull/1008))
- mcp: add Cacheable fields to DiscoverResult by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1022](https://github.com/modelcontextprotocol/go-sdk/pull/1022))

## HTTP standardization ( [SEP-2243](https://github.com/modelcontextprotocol/modelcontextprotocol/pull/2243))

The streamable HTTP transport now mirrors selected fields from the JSON-RPC body into HTTP headers ( `Mcp-Method`, `Mcp-Name`, `Mcp-Protocol-Version`, `Mcp-Param-*`) so network intermediaries can route and observe MCP traffic without deep packet inspection. Tools can declare per-parameter passthrough via `x-mcp-header` annotations on their input schema. Body↔header mismatches return `-32020 HeaderMismatch`.

- mcp: HTTP Header Standardization for `x-mcp-header` by [@guglielmo-san](https://github.com/guglielmo-san) ( [#915](https://github.com/modelcontextprotocol/go-sdk/pull/915))
- mcp: fix http-standardization (SEP-2243) by [@guglielmo-san](https://github.com/guglielmo-san) ( [#1010](https://github.com/modelcontextprotocol/go-sdk/pull/1010))

## Authorization improvements

- mcp: align resource not found error code with [SEP-2164](https://github.com/modelcontextprotocol/modelcontextprotocol/pull/2164) by [@yarolegovich](https://github.com/yarolegovich) ( [#931](https://github.com/modelcontextprotocol/go-sdk/pull/931))
- mcp: OIDC-Flavored Refresh Token Guidance ( [SEP-2207](https://github.com/modelcontextprotocol/modelcontextprotocol/pull/2207)) by [@guglielmo-san](https://github.com/guglielmo-san) ( [#939](https://github.com/modelcontextprotocol/go-sdk/pull/939))
- mcp: Add client-side scope accumulation ( [SEP-2350](https://github.com/modelcontextprotocol/modelcontextprotocol/pull/2350)) by [@guglielmo-san](https://github.com/guglielmo-san) ( [#944](https://github.com/modelcontextprotocol/go-sdk/pull/944))
- mcp: add optional issuer validator for pre-registered client validation ( [SEP-2352](https://github.com/modelcontextprotocol/modelcontextprotocol/pull/2352)) by [@guglielmo-san](https://github.com/guglielmo-san) ( [#946](https://github.com/modelcontextprotocol/go-sdk/pull/946))
- auth: issuer mix-up mitigation ( [SEP-2468](https://github.com/modelcontextprotocol/modelcontextprotocol/pull/2468)) by [@max-stytch](https://github.com/max-stytch) ( [#859](https://github.com/modelcontextprotocol/go-sdk/pull/859))
- Compare auth server metadata issuer ignoring trailing slash by [@gainsley](https://github.com/gainsley) ( [#955](https://github.com/modelcontextprotocol/go-sdk/pull/955))
- auth: bind refreshing token source to a background context, not the request ctx by [@toabctl](https://github.com/toabctl) ( [#988](https://github.com/modelcontextprotocol/go-sdk/pull/988))
- auth: add `ClockSkew` option to `RequireBearerTokenOptions` by [@BorisTyshkevich](https://github.com/BorisTyshkevich) ( [#969](https://github.com/modelcontextprotocol/go-sdk/pull/969))
- auth: add `AllowMissingExpiration` option to `RequireBearerTokenOptions` by [@BorisTyshkevich](https://github.com/BorisTyshkevich) ( [#971](https://github.com/modelcontextprotocol/go-sdk/pull/971))
- oauthex: add `MatchesResource` helper (RFC 9728/8707 audience comparison) by [@BorisTyshkevich](https://github.com/BorisTyshkevich) ( [#970](https://github.com/modelcontextprotocol/go-sdk/pull/970))
- fix: handle `oauth2.RetrieveError` during token refresh by [@smlx](https://github.com/smlx) ( [#917](https://github.com/modelcontextprotocol/go-sdk/pull/917))

## Behavior Changes guarded by MCPGODEBUG

Five new escape-hatch flags were added to restore previous behavior. All will be removed in v1.9.0.

- **`customresnotfounderrcode=1`** — restore the old `-32002` code for `ResourceNotFoundError`.
- **`hintomitempty=1`** — restore `omitempty` on `ToolAnnotations.ReadOnlyHint` and `IdempotentHint`. The default now always serializes these fields because the Go types are bare `bool` (not `*bool`), so omitting `false` made it indistinguishable from "unset".
- **`allowsessionsinstateless=1`** — restore session-id handling on stateless streamable HTTP servers (read/write `Mcp-Session-Id`, accept `DELETE`). The default behavior is now what the spec requires: stateless servers ignore session IDs entirely and return `405 Method Not Allowed` for `DELETE`.
- **`nomethodnotfoundcodeinerror=1`** — restore the previous STDIO behavior where the JSON-RPC `MethodNotFound` ( `-32601`) code is omitted from the error response for unhandled methods. The default now includes the code.
- **`noprotocolerrorbody=1`** — restore the previous streamable HTTP client behavior of not decoding the JSON-RPC error body of a non-2xx HTTP response. The default now surfaces the underlying JSON-RPC error.

## Other Changes to the SDK

- mcp: close HTTP response body...

[Read more](https://github.com/modelcontextprotocol/go-sdk/releases/tag/v1.7.0-pre.1)

## v1.6.1

This release adds an MCPGODEBUG flag to opt out of the Content-Type check on POST requests.

## Behavior Changes

Prior to v1.6.0 (v1.4.0...v1.5.0), the Content-Type check on POST requests was gated by the same `disablecrossoriginprotection` MCPGODEBUG flag as the cross-origin protection. In v1.6.0, the cross-origin protection was disabled by default (replaced by the opt-in `enableoriginverification` flag), but the Content-Type check was kept on unconditionally, leaving no way to disable it.

This release restores an escape hatch for both the Streamable HTTP and SSE transports: setting `MCPGODEBUG=disablecontenttypecheck=1` skips the `Content-Type: application/json` validation on POST requests.

See [#957](https://github.com/modelcontextprotocol/go-sdk/issues/957).

## What's Changed

- mcp: add MCPGPDEBUG for opt-in Content-Type check by [@guglielmo-san](https://github.com/guglielmo-san) in [#972](https://github.com/modelcontextprotocol/go-sdk/pull/972)

**Full Changelog**: [`v1.6.0...v1.6.1`](https://github.com/modelcontextprotocol/go-sdk/compare/v1.6.0...v1.6.1)