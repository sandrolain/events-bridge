---
url: https://github.com/mark3labs/mcp-go/releases
title: Releases · mark3labs/mcp-go · GitHub
saved_at: "2026-12-01T08:40:12Z"
description: "A Go implementation of the Model Context Protocol (MCP), enabling seamless integration between LLM applications and external data sources and tools. - Releases · mark3labs/mcp-go"
---

# Releases · mark3labs/mcp-go · GitHub

## Release v1.7.0

```
v1.7.0 - Progress notifications, tracing updates, and reliability fixes

Features:
- Add SendProgressNotificationToClient (#1315)
- Use OpenTelemetry MCP semantic convention attribute names (#1363)

Fixes:
- Prevent lost updates to session tools, resources, and templates (#1304, #1360)
- Correct Streamable HTTP listener lifecycle and cancelled request handling
- Preserve initialize headers during discovery and escape SSE session IDs
- Honor decoded tool argument changes and marshal URI templates correctly
- Tighten JSON-RPC, schema, and parameter-header validation
- Fix pagination ordering, final-page cursors, and resource template dispatch
- Return internal errors for unencodable handler results

Performance:
- Avoid unnecessary schema and structured-result copies (#1272, #1298)

Tests:
- Expand concurrent session resource and stream lifecycle coverage
```

## Release v1.6.0

## What's Changed

- fix(server): allow the MCP protocol headers in the default CORS preflight by [@dfedoryshchev](https://github.com/dfedoryshchev) in [#1023](https://github.com/mark3labs/mcp-go/pull/1023)
- fix(transport): cancel GET listener context before closing body by [@o-mid](https://github.com/o-mid) in [#1035](https://github.com/mark3labs/mcp-go/pull/1035)
- fix(server): return errors for cancelled legacy task results by [@OUAO-FRANK](https://github.com/OUAO-FRANK) in [#1157](https://github.com/mark3labs/mcp-go/pull/1157)
- fix(client): stop the listener reading the global retry interval by [@raven-clown](https://github.com/raven-clown) in [#1155](https://github.com/mark3labs/mcp-go/pull/1155)
- perf(server): stop re-parsing requests on the way to the handler by [@raven-clown](https://github.com/raven-clown) in [#1154](https://github.com/mark3labs/mcp-go/pull/1154)
- fix(oauth): refuse an empty PKCE challenge or verifier by [@raven-clown](https://github.com/raven-clown) in [#1151](https://github.com/mark3labs/mcp-go/pull/1151)
- fix(server): give replay callbacks their own copy of each event by [@raven-clown](https://github.com/raven-clown) in [#1150](https://github.com/mark3labs/mcp-go/pull/1150)
- fix(mcp): drop omitted notification params when decoding into a reused value by [@raven-clown](https://github.com/raven-clown) in [#1149](https://github.com/mark3labs/mcp-go/pull/1149)
- fix(mcp): accept structured-only tool results without content by [@raven-clown](https://github.com/raven-clown) in [#1148](https://github.com/mark3labs/mcp-go/pull/1148)
- feat(mcp): omit empty tool annotations and add WithoutDefaultAnnotations by [@raven-clown](https://github.com/raven-clown) in [#1146](https://github.com/mark3labs/mcp-go/pull/1146)
- fix(server): preserve escaped protected resource metadata paths by [@wozhenbang2004](https://github.com/wozhenbang2004) in [#1144](https://github.com/mark3labs/mcp-go/pull/1144)
- fix(server): use RawArguments and RawStructuredContent in schema validators by [@ar8327](https://github.com/ar8327) in [#1140](https://github.com/mark3labs/mcp-go/pull/1140)
- fix(transport): forward RequiresLegacyProtocol and SetConnectionLostHandler through LoggingTransport by [@serhiizghama](https://github.com/serhiizghama) in [#1096](https://github.com/mark3labs/mcp-go/pull/1096)
- test(e2e): pin that a resumed stream closes after a live response by [@Trenyx](https://github.com/Trenyx) in [#1160](https://github.com/mark3labs/mcp-go/pull/1160)
- feat: add WithRequestClientCapabilities for per-request capabilities by [@roroghost17](https://github.com/roroghost17) in [#1162](https://github.com/mark3labs/mcp-go/pull/1162)
- fix(mcp): retain empty content arrays in task results by [@flysheep-ai](https://github.com/flysheep-ai) in [#1185](https://github.com/mark3labs/mcp-go/pull/1185)
- fix(sse): reject notifications after transport closure by [@flysheep-ai](https://github.com/flysheep-ai) in [#1183](https://github.com/mark3labs/mcp-go/pull/1183)
- fix(transport): allow notification handlers to replace themselves by [@yangjj-iso](https://github.com/yangjj-iso) in [#1179](https://github.com/mark3labs/mcp-go/pull/1179)
- fix(mcp): preserve exact integers in tool argument slices by [@flysheep-ai](https://github.com/flysheep-ai) in [#1174](https://github.com/mark3labs/mcp-go/pull/1174)
- fix(transport): handle the final stdio message when it has no trailing newline by [@raven-clown](https://github.com/raven-clown) in [#1172](https://github.com/mark3labs/mcp-go/pull/1172)
- docs(stdio): route server diagnostics to stderr by [@dajiaohuang](https://github.com/dajiaohuang) in [#1194](https://github.com/mark3labs/mcp-go/pull/1194)
- fix(mcp): preserve declared schema dialects and keyword precision by [@po-et](https://github.com/po-et) in [#1008](https://github.com/mark3labs/mcp-go/pull/1008)
- feat(transport): make continuous-listening reconnect backoff configurable by [@as992949791](https://github.com/as992949791) in [#995](https://github.com/mark3labs/mcp-go/pull/995)
- fix(transport): refuse cross-origin redirects in default HTTP clients (GO-2026-6911) by [@hymns](https://github.com/hymns) in [#1192](https://github.com/mark3labs/mcp-go/pull/1192)
- fix(transport): coordinate session publication with Close by [@akshathayadav378-boop](https://github.com/akshathayadav378-boop) in [#1227](https://github.com/mark3labs/mcp-go/pull/1227)
- fix(client/transport): accept a numeric expires\_at in token responses by [@simranjeetc](https://github.com/simranjeetc) in [#1222](https://github.com/mark3labs/mcp-go/pull/1222)
- docs(client): fix sampling guide examples for current APIs by [@halcyon-r](https://github.com/halcyon-r) in [#1201](https://github.com/mark3labs/mcp-go/pull/1201)
- fix(inprocess): honor notification subscription filters by [@feiiiiii5](https://github.com/feiiiiii5) in [#1177](https://github.com/mark3labs/mcp-go/pull/1177)
- feat(server): add WithAllowedHosts to protect non-loopback binds from DNS rebinding by [@creatorKoo](https://github.com/creatorKoo) in [#1170](https://github.com/mark3labs/mcp-go/pull/1170)
- fix(server): reject duplicate in-flight request IDs by [@sparklyi](https://github.com/sparklyi) in [#1236](https://github.com/mark3labs/mcp-go/pull/1236)
- fix(transport): reject StreamableHTTP Start after Close by [@kuLm1Fs](https://github.com/kuLm1Fs) in [#1198](https://github.com/mark3labs/mcp-go/pull/1198)
- fix(server): reject unmatched resource template variables by [@remote-controlled-man](https://github.com/remote-controlled-man) in [#1248](https://github.com/mark3labs/mcp-go/pull/1248)
- fix(mcp): reject malformed JSON before saving schema caches by [@remote-controlled-man](https://github.com/remote-controlled-man) in [#1246](https://github.com/mark3labs/mcp-go/pull/1246)
- fix(sse): return ErrTransportClosed from closed requests by [@mousseinga](https://github.com/mousseinga) in [#1244](https://github.com/mark3labs/mcp-go/pull/1244)
- test(server): cover foreign-Host rejection for SSE streams and sessions by [@creatorKoo](https://github.com/creatorKoo) in [#1241](https://github.com/mark3labs/mcp-go/pull/1241)
- fix(server): close modern subscription streams during shutdown by [@halcyon-r](https://github.com/halcyon-r) in [#1239](https://github.com/mark3labs/mcp-go/pull/1239)
- fix(mcp): honor JSON string options in struct schemas by [@remote-controlled-man](https://github.com/remote-controlled-man) in [#1251](https://github.com/mark3labs/mcp-go/pull/1251)
- fix(server): deliver request-scoped roots/list and sampling on the originating POST stream by [@jamestexas](https://github.com/jamestexas) in [#1224](https://github.com/mark3labs/mcp-go/pull/1224)
- fix(mcp): report non-array tool\_result content when parsing sampling messages by [@powerman2026](https://github.com/powerman2026) in [#1265](https://github.com/mark3labs/mcp-go/pull/1265)
- fix(mcp): keep required property names unique during tool construction by [@powerman2026](https://github.com/powerman2026) in [#1264](https://github.com/mark3labs/mcp-go/pull/1264)
- fix(mcp): ignore Required in primitive array item schemas by [@powerman2026](https://github.com/powerman2026) in [#1263](https://github.com/mark3labs/mcp-go/pull/1263)
- fix(mcp): accept pointer-backed content in type helpers by [@powerman2026](https://github.com/powerman2026) in [#1262](https://github.com/mark3labs/mcp-go/pull/1262)
- fix(server): reject JSON-RPC member names that differ from the defined ones only by case by [@kanywst](https://github.com/kanywst) in [#1166](https://github.com/mark3labs/mcp-go/pull/1166)
- fix(server): don't cancel a task when its tools/call request returns by [@Cassian433](https://github.com/Cassian433) in [#1054](https://github.com/mark3labs/mcp-go/pull/1054)

## New Contributors

- [@OUAO-FRANK](https://github.com/OUAO-FRANK) made their first contribution in [#1157](https://github.com/mark3labs/mcp-go/pull/1157)
- [@wozhenbang2004](https://github.com/wozhenbang2004) made their first contribution in [#1144](https://github.com/mark3labs/mcp-go/pull/1144)
- [@ar8327](https://github.com/ar8327) made their first contribution in [#1140](https://github.com/mark3labs/mcp-go/pull/1140)
- [@Trenyx](https://github.com/Trenyx) made their first contribution in [#1160](https://github.com/mark3labs/mcp-go/pull/1160)
- [@roroghost17](https://github.com/roroghost17) made their first contribution in [#1162](https://github.com/mark3labs/mcp-go/pull/1162)
- [@flysheep-ai](https://github.com/flysheep-ai) made their first contribution in [#1185](https://github.com/mark3labs/mcp-go/pull/1185)
- [@yangjj-iso](https://github.com/yangjj-iso) made their first contribution in [#1179](https://github.com/mark3labs/mcp-go/pull/1179)
- [@dajiaohuang](https://github.com/dajiaohuang) made their first contribution in [#1194](https://github.com/mark3labs/mcp-go/pull/1194)
- [@as992949791](https://github.com/as992949791) made their first contribution in [#995](https://github.com/mark3labs/mcp-go/pull/995)
- [@hymns](https://github.com/hymns) made their first contribution in [#1192](https://github.com/mark3labs/mcp-go/pull/1192)
- [@akshathayadav378-boop](https://github.com/akshathayadav378-boop) made their first contribution in [#1227](https://github.com/mark3labs/mcp-go/pull/1227)
- [@simranjeetc](https://github.com/simranjeetc) made their first contribution in [#1222](https://github.com/mark3labs/mcp-go/pull/1222)
- [@halcyon-r](https://github.com/halcyon-r) made their first contribution in [#1201](https://github.com/mark3labs/mcp-go/pull/1201)
- [@feiiiiii5](https://github.com/feiiiiii5) made their first contribution in [#1177](https://github.com/mark3labs/mcp-go/pull/1177)
- [@creatorKoo](https://github.com/creatorKoo) made their first contribution in [#1170](https://github.com/mark3labs/mcp-go/pull/1170)
- [@sparklyi](https://github.com/sparklyi) made their first contribution in [#1236](https://github.com/mark3labs/mcp-go/pull/1236)
- [@kuLm1Fs](https://github.com/kuLm1Fs) made their first contribution in [#1198](https://github.com/mark3labs/mcp-go/pull/1198)
- [@remote-controlled-man](https://github.com/remote-controlled-man) made their first contribution in [#1248](https://github.com/mark3labs/mcp-go/pull/1248)
- [@mousseinga](https://github.com/mousseinga) made their first contribution in [#1244](https://github.com/mark3labs/mcp-go/pull/1244)
- [@jamestexas](https://github.com/jamestexas) made their first contribution in [#1224](https://github.com/mark3labs/mcp-go/pull/1224)
- [@powerman2026](https://github.com/powerman2026) made their first contribution in [#1265](https://github.com/mark3labs/mcp-go/pull/1265)
- [@kanywst](https://github.com/kanywst) made their first contribution in [#1166](https://github.com/mark3labs/mcp-go/pull/1166)
- [@Cassian433](https://github.com/Cassian433) made their first contribution in [#1054](https://github.com/mark3labs/mcp-go/pull/1054)

**Full Changelog**: [`v1.5.0...v1.6.0`](https://github.com/mark3labs/mcp-go/compare/v1.5.0...v1.6.0)

## Release v1.5.0

## What's Changed

- fix(server): send a request's notifications on its POST stream by [@QuentinBisson](https://github.com/QuentinBisson) in [#1117](https://github.com/mark3labs/mcp-go/pull/1117)
- fix(server): bound the request body read by the SSE message endpoint by [@QuentinBisson](https://github.com/QuentinBisson) in [#1119](https://github.com/mark3labs/mcp-go/pull/1119)
- fix(client): bound the messages the HTTP transports read from the server by [@QuentinBisson](https://github.com/QuentinBisson) in [#1121](https://github.com/mark3labs/mcp-go/pull/1121)
- fix(oauth): accept case variants of localhost redirect hosts by [@ezynda3](https://github.com/ezynda3) in [#1125](https://github.com/mark3labs/mcp-go/pull/1125)
- fix(stdio): cancel tool calls still waiting for a worker by [@jaeminbird](https://github.com/jaeminbird) in [#1129](https://github.com/mark3labs/mcp-go/pull/1129)
- feat(client): add WithManualInputRoundTrips for caller-driven input by [@dougkirkley](https://github.com/dougkirkley) in [#1132](https://github.com/mark3labs/mcp-go/pull/1132)
- fix(stdio): answer tool calls still queued when input ends by [@sarankumar1325](https://github.com/sarankumar1325) in [#1134](https://github.com/mark3labs/mcp-go/pull/1134)
- fix(server): refuse subscriptions/listen when the response cannot stream by [@zerone0x](https://github.com/zerone0x) in [#1138](https://github.com/mark3labs/mcp-go/pull/1138)

## New Contributors

- [@jaeminbird](https://github.com/jaeminbird) made their first contribution in [#1129](https://github.com/mark3labs/mcp-go/pull/1129)
- [@dougkirkley](https://github.com/dougkirkley) made their first contribution in [#1132](https://github.com/mark3labs/mcp-go/pull/1132)
- [@sarankumar1325](https://github.com/sarankumar1325) made their first contribution in [#1134](https://github.com/mark3labs/mcp-go/pull/1134)
- [@zerone0x](https://github.com/zerone0x) made their first contribution in [#1138](https://github.com/mark3labs/mcp-go/pull/1138)

**Full Changelog**: [`v1.4.0...v1.5.0`](https://github.com/mark3labs/mcp-go/compare/v1.4.0...v1.5.0)

## Release v1.4.0

## What's Changed

- fix(mcp): preserve integer request IDs across decoding and cancellation by [@mikamikasuki](https://github.com/mikamikasuki) in [#1032](https://github.com/mark3labs/mcp-go/pull/1032)
- fix(server): replace resource and prompt registries atomically by [@rudycelekli](https://github.com/rudycelekli) in [#1072](https://github.com/mark3labs/mcp-go/pull/1072)
- fix(server): unlock when Start fails with a conflicting address by [@hmdsefi](https://github.com/hmdsefi) in [#1083](https://github.com/mark3labs/mcp-go/pull/1083)
- fix(server): generate unique in-process session IDs by [@pbednarcik](https://github.com/pbednarcik) in [#1091](https://github.com/mark3labs/mcp-go/pull/1091)
- fix(server): order task hooks; a cancel during the created hook reaches the handler by [@pbednarcik](https://github.com/pbednarcik) in [#1093](https://github.com/mark3labs/mcp-go/pull/1093)
- fix(mcp): distinguish package paths in schema cache keys by [@po-et](https://github.com/po-et) in [#1094](https://github.com/mark3labs/mcp-go/pull/1094)
- fix: clean up stdio processes when Close races with startup by [@allenflux](https://github.com/allenflux) in [#1095](https://github.com/mark3labs/mcp-go/pull/1095)
- fix(server): render validation errors with jsonschema LocalizedString by [@SamuelMolero26](https://github.com/SamuelMolero26) in [#1099](https://github.com/mark3labs/mcp-go/pull/1099)
- test(transport): make the SSE custom client timeout test deterministic by [@raven-clown](https://github.com/raven-clown) in [#1100](https://github.com/mark3labs/mcp-go/pull/1100)
- fix(otel): leave nil \_meta nil when there is no trace context to inject by [@rudycelekli](https://github.com/rudycelekli) in [#1101](https://github.com/mark3labs/mcp-go/pull/1101)
- fix(server): process the final stdio message when it has no trailing newline by [@rudycelekli](https://github.com/rudycelekli) in [#1103](https://github.com/mark3labs/mcp-go/pull/1103)
- fix(mcp): retain fixed array lengths in schema tag fallback by [@rudycelekli](https://github.com/rudycelekli) in [#1056](https://github.com/mark3labs/mcp-go/pull/1056)
- fix(mcp): recognize pointer protocol errors in classification helpers by [@rudycelekli](https://github.com/rudycelekli) in [#1058](https://github.com/mark3labs/mcp-go/pull/1058)
- fix(server): avoid overflow with large positive pagination limits by [@rudycelekli](https://github.com/rudycelekli) in [#1062](https://github.com/mark3labs/mcp-go/pull/1062)
- fix(server): invoke middleware factories outside registration lock by [@rudycelekli](https://github.com/rudycelekli) in [#1068](https://github.com/mark3labs/mcp-go/pull/1068)
- fix(server): stop dropping notifications when no event store is configured by [@Sriram-PR](https://github.com/Sriram-PR) in [#1097](https://github.com/mark3labs/mcp-go/pull/1097)
- fix(oauth): derive fallback endpoints from server origin by [@skulitom](https://github.com/skulitom) in [#1098](https://github.com/mark3labs/mcp-go/pull/1098)
- fix(transport): reset the SSE event type after an event with no data by [@rudycelekli](https://github.com/rudycelekli) in [#1104](https://github.com/mark3labs/mcp-go/pull/1104)
- fix(client): retain registered resource subscriptions for Listen by [@rudycelekli](https://github.com/rudycelekli) in [#1064](https://github.com/mark3labs/mcp-go/pull/1064)
- fix(oauth): send application\_type during dynamic client registration by [@po-et](https://github.com/po-et) in [#1003](https://github.com/mark3labs/mcp-go/pull/1003)
- feat(oauth): bind authorization callbacks to their initiating transaction by [@po-et](https://github.com/po-et) in [#1006](https://github.com/mark3labs/mcp-go/pull/1006)

## New Contributors

- [@Sriram-PR](https://github.com/Sriram-PR) made their first contribution in [#1097](https://github.com/mark3labs/mcp-go/pull/1097)
- [@skulitom](https://github.com/skulitom) made their first contribution in [#1098](https://github.com/mark3labs/mcp-go/pull/1098)

**Full Changelog**: [`v1.3.0...v1.4.0`](https://github.com/mark3labs/mcp-go/compare/v1.3.0...v1.4.0)

## Release v1.3.0

## What's Changed

- server: extract x-mcp-header bindings once at registration instead of on every tools/call by [@pbednarcik](https://github.com/pbednarcik) in [#1025](https://github.com/mark3labs/mcp-go/pull/1025)
- fix(mcp): clear stale payloads when decoding tool results by [@takiAA](https://github.com/takiAA) in [#1036](https://github.com/mark3labs/mcp-go/pull/1036)
- fix(mcp): preserve URL elicitation errors in structured handlers by [@sol713](https://github.com/sol713) in [#1051](https://github.com/mark3labs/mcp-go/pull/1051)
- fix(server): treat a non-positive pagination limit as no paging by [@hmdsefi](https://github.com/hmdsefi) in [#1047](https://github.com/mark3labs/mcp-go/pull/1047)
- fix(server): don't skip equally named resources when paginating by [@po-et](https://github.com/po-et) in [#991](https://github.com/mark3labs/mcp-go/pull/991)
- fix(client): avoid legacy initialization after modern discovery by [@po-et](https://github.com/po-et) in [#997](https://github.com/mark3labs/mcp-go/pull/997)
- fix(mcp): clear omitted arguments on repeated request decoding by [@allenflux](https://github.com/allenflux) in [#1050](https://github.com/mark3labs/mcp-go/pull/1050)
- fix(client): allow registration from notification handlers by [@sol713](https://github.com/sol713) in [#1074](https://github.com/mark3labs/mcp-go/pull/1074)
- fix(server): expose explicitly marked handler errors by [@FlameHost10](https://github.com/FlameHost10) in [#1078](https://github.com/mark3labs/mcp-go/pull/1078)
- fix(mcp): preserve array-valued tool schema types by [@Placidoe](https://github.com/Placidoe) in [#1077](https://github.com/mark3labs/mcp-go/pull/1077)
- fix(client): preserve supplied initial round trip parameters by [@rudycelekli](https://github.com/rudycelekli) in [#1061](https://github.com/mark3labs/mcp-go/pull/1061)
- fix(transport): report HTTP status for non JSON-RPC error bodies by [@raven-clown](https://github.com/raven-clown) in [#1042](https://github.com/mark3labs/mcp-go/pull/1042)
- fix(transport): allow registration hooks to close in-process sessions by [@rudycelekli](https://github.com/rudycelekli) in [#1073](https://github.com/mark3labs/mcp-go/pull/1073)
- fix(mcp): preserve structured JSON through task result round trips by [@rudycelekli](https://github.com/rudycelekli) in [#1066](https://github.com/mark3labs/mcp-go/pull/1066)
- fix(mcp): validate standalone integer argument conversions by [@ezynda3](https://github.com/ezynda3) in [#1087](https://github.com/mark3labs/mcp-go/pull/1087)
- fix(mcp): preserve additional tool schema keywords by [@ezynda3](https://github.com/ezynda3) in [#1088](https://github.com/mark3labs/mcp-go/pull/1088)
- feat(oauth): bind client credentials to authorization server issuer by [@ezynda3](https://github.com/ezynda3) in [#1089](https://github.com/mark3labs/mcp-go/pull/1089)
- fix(mcp): replace output schemas without retaining old fields by [@rudycelekli](https://github.com/rudycelekli) in [#1055](https://github.com/mark3labs/mcp-go/pull/1055)
- fix(mcp): preserve caller metadata map ownership by [@rudycelekli](https://github.com/rudycelekli) in [#1057](https://github.com/mark3labs/mcp-go/pull/1057)
- fix(mcp): preserve empty arrays in result parser round trips by [@rudycelekli](https://github.com/rudycelekli) in [#1060](https://github.com/mark3labs/mcp-go/pull/1060)
- feat(client): report tools excluded for invalid x-mcp-header annotations by [@gu-feng418](https://github.com/gu-feng418) in [#1079](https://github.com/mark3labs/mcp-go/pull/1079)
- fix(mcp): let WithRawInputSchema replace the default input schema by [@hmdsefi](https://github.com/hmdsefi) in [#1082](https://github.com/mark3labs/mcp-go/pull/1082)
- fix(server): serialize stdio session requests with other writes by [@hmdsefi](https://github.com/hmdsefi) in [#1084](https://github.com/mark3labs/mcp-go/pull/1084)
- fix(transport): don't take SSE server requests as responses by [@hmdsefi](https://github.com/hmdsefi) in [#1085](https://github.com/mark3labs/mcp-go/pull/1085)
- feat(server): limit the size of a tool result by [@hmdsefi](https://github.com/hmdsefi) in [#1048](https://github.com/mark3labs/mcp-go/pull/1048)
- fix(server): invoke task lifecycle observers after unlocking by [@rudycelekli](https://github.com/rudycelekli) in [#1065](https://github.com/mark3labs/mcp-go/pull/1065)
- fix(transport): include client session in in-process notifications by [@rudycelekli](https://github.com/rudycelekli) in [#1067](https://github.com/mark3labs/mcp-go/pull/1067)
- fix(mcp): return encodable errors for invalid structured results by [@rudycelekli](https://github.com/rudycelekli) in [#1069](https://github.com/mark3labs/mcp-go/pull/1069)
- fix(client): allow failed listener callbacks to stop their stream by [@rudycelekli](https://github.com/rudycelekli) in [#1070](https://github.com/mark3labs/mcp-go/pull/1070)
- fix(mcp): retain typed task status fields and result envelopes by [@rudycelekli](https://github.com/rudycelekli) in [#1071](https://github.com/mark3labs/mcp-go/pull/1071)

## New Contributors

- [@takiAA](https://github.com/takiAA) made their first contribution in [#1036](https://github.com/mark3labs/mcp-go/pull/1036)
- [@sol713](https://github.com/sol713) made their first contribution in [#1051](https://github.com/mark3labs/mcp-go/pull/1051)
- [@allenflux](https://github.com/allenflux) made their first contribution in [#1050](https://github.com/mark3labs/mcp-go/pull/1050)
- [@Placidoe](https://github.com/Placidoe) made their first contribution in [#1077](https://github.com/mark3labs/mcp-go/pull/1077)
- [@rudycelekli](https://github.com/rudycelekli) made their first contribution in [#1061](https://github.com/mark3labs/mcp-go/pull/1061)
- [@raven-clown](https://github.com/raven-clown) made their first contribution in [#1042](https://github.com/mark3labs/mcp-go/pull/1042)
- [@gu-feng418](https://github.com/gu-feng418) made their first contribution in [#1079](https://github.com/mark3labs/mcp-go/pull/1079)

**Full Changelog**: [`v1.2.1...v1.3.0`](https://github.com/mark3labs/mcp-go/compare/v1.2.1...v1.3.0)

## Release v1.2.1

## Release v1.2.0

## What's Changed

- fix(client): don't write transport and trace headers into the caller's header map by [@serhiizghama](https://github.com/serhiizghama) in [#1028](https://github.com/mark3labs/mcp-go/pull/1028)
- fix(server): preserve typed JSON-RPC handler errors by [@FlameHost10](https://github.com/FlameHost10) in [#1027](https://github.com/mark3labs/mcp-go/pull/1027)
- fix(server): send empty arrays instead of null in results by [@po-et](https://github.com/po-et) in [#989](https://github.com/mark3labs/mcp-go/pull/989)
- fix(server): reject missing client capabilities with invalid params by [@po-et](https://github.com/po-et) in [#990](https://github.com/mark3labs/mcp-go/pull/990)
- fix(server): send URLElicitationRequiredError from handlers as -32042 by [@po-et](https://github.com/po-et) in [#992](https://github.com/mark3labs/mcp-go/pull/992)
- fix(streamable-http): deliver notifications on modern subscriptions/listen streams by [@po-et](https://github.com/po-et) in [#993](https://github.com/mark3labs/mcp-go/pull/993)
- fix(mcp): parse an input\_required tool result that has no content by [@po-et](https://github.com/po-et) in [#994](https://github.com/mark3labs/mcp-go/pull/994)
- fix(client): exclude tools with invalid x-mcp-header annotations by [@po-et](https://github.com/po-et) in [#996](https://github.com/mark3labs/mcp-go/pull/996)
- test(client): remove the mock server's build cache after building it by [@po-et](https://github.com/po-et) in [#998](https://github.com/mark3labs/mcp-go/pull/998)
- fix(server): report handlers that return no result as internal errors by [@po-et](https://github.com/po-et) in [#999](https://github.com/mark3labs/mcp-go/pull/999)
- fix(sse): send a recovered panic's error with the request's id by [@po-et](https://github.com/po-et) in [#1000](https://github.com/mark3labs/mcp-go/pull/1000)
- fix(mcp): accept an Mcp-Param header sent with an empty value by [@po-et](https://github.com/po-et) in [#1001](https://github.com/mark3labs/mcp-go/pull/1001)
- fix(stdio): recover handler panics on the read loop by [@po-et](https://github.com/po-et) in [#1002](https://github.com/mark3labs/mcp-go/pull/1002)
- fix(oauth): reject authorization server metadata for another issuer by [@po-et](https://github.com/po-et) in [#1004](https://github.com/mark3labs/mcp-go/pull/1004)
- fix(oauth): authenticate at the token endpoint the way the server supports by [@po-et](https://github.com/po-et) in [#1005](https://github.com/mark3labs/mcp-go/pull/1005)
- fix(client): resume an SSE response stream the server ends early by [@po-et](https://github.com/po-et) in [#1010](https://github.com/mark3labs/mcp-go/pull/1010)
- fix(client): don't answer a server's request with null by [@po-et](https://github.com/po-et) in [#1011](https://github.com/mark3labs/mcp-go/pull/1011)
- fix(server): run a session's own tool when it is called as a task by [@po-et](https://github.com/po-et) in [#1012](https://github.com/mark3labs/mcp-go/pull/1012)
- fix(oauth): share one token refresh among concurrent callers by [@po-et](https://github.com/po-et) in [#1013](https://github.com/mark3labs/mcp-go/pull/1013)
- fix(oauth): discover the authorization server again after a failure by [@po-et](https://github.com/po-et) in [#1014](https://github.com/mark3labs/mcp-go/pull/1014)
- fix(oauth): send a token without a type as a bearer token by [@po-et](https://github.com/po-et) in [#1015](https://github.com/mark3labs/mcp-go/pull/1015)
- fix(client): cancel requests over stdio when their context ends by [@po-et](https://github.com/po-et) in [#1016](https://github.com/mark3labs/mcp-go/pull/1016)
- fix(sse): wait for room in the event queue instead of dropping a response by [@po-et](https://github.com/po-et) in [#1017](https://github.com/mark3labs/mcp-go/pull/1017)
- fix(client): support re-initializing after the server ends the session by [@po-et](https://github.com/po-et) in [#1018](https://github.com/mark3labs/mcp-go/pull/1018)
- fix(client): follow pagination cursors when listing tasks by [@o-mid](https://github.com/o-mid) in [#1020](https://github.com/mark3labs/mcp-go/pull/1020)
- fix(mcp): omit empty completion context arguments by [@hmdsefi](https://github.com/hmdsefi) in [#1024](https://github.com/mark3labs/mcp-go/pull/1024)
- perf(server): touch a known session without allocating by [@pbednarcik](https://github.com/pbednarcik) in [#1026](https://github.com/mark3labs/mcp-go/pull/1026)
- fix: parse sampling content sent as an array by [@hmdsefi](https://github.com/hmdsefi) in [#1029](https://github.com/mark3labs/mcp-go/pull/1029)
- fix(server): reject an unsupported MCP-Protocol-Version header by [@hmdsefi](https://github.com/hmdsefi) in [#1030](https://github.com/mark3labs/mcp-go/pull/1030)
- fix(mcp): keep structuredContent on tool\_result content by [@hmdsefi](https://github.com/hmdsefi) in [#1031](https://github.com/mark3labs/mcp-go/pull/1031)
- fix(client): reject repeated pagination cursors on list APIs by [@o-mid](https://github.com/o-mid) in [#1033](https://github.com/mark3labs/mcp-go/pull/1033)
- test(conformance): add official MCP server suite to CI by [@mikamikasuki](https://github.com/mikamikasuki) in [#1038](https://github.com/mark3labs/mcp-go/pull/1038)

## New Contributors

- [@po-et](https://github.com/po-et) made their first contribution in [#989](https://github.com/mark3labs/mcp-go/pull/989)
- [@o-mid](https://github.com/o-mid) made their first contribution in [#1020](https://github.com/mark3labs/mcp-go/pull/1020)
- [@hmdsefi](https://github.com/hmdsefi) made their first contribution in [#1024](https://github.com/mark3labs/mcp-go/pull/1024)
- [@pbednarcik](https://github.com/pbednarcik) made their first contribution in [#1026](https://github.com/mark3labs/mcp-go/pull/1026)
- [@mikamikasuki](https://github.com/mikamikasuki) made their first contribution in [#1038](https://github.com/mark3labs/mcp-go/pull/1038)

**Full Changelog**: [`v1.1.1...v1.2.0`](https://github.com/mark3labs/mcp-go/compare/v1.1.1...v1.2.0)

## Release v1.1.1

```
v1.1.1 - Bug fixes for stdio concurrency, pagination, tasks and resou…
```

## Release v1.1.0

```
v1.1.0 - In-process client options, roots handler support, and transp…
```

## Release v1.0.0

## What's Changed

- feat(mcp,server,client): support the 2026-07-28 specification by [@ezynda3](https://github.com/ezynda3) in [#951](https://github.com/mark3labs/mcp-go/pull/951)
- fix: report correct item index in RequireIntSlice conversion error by [@serhiizghama](https://github.com/serhiizghama) in [#958](https://github.com/mark3labs/mcp-go/pull/958)
- fix(transport): prevent SSE client panics on duplicate endpoint and concurrent close by [@GerardGao](https://github.com/GerardGao) in [#964](https://github.com/mark3labs/mcp-go/pull/964)
- fix(mcp): carry \_meta on ResourceLink content by [@serhiizghama](https://github.com/serhiizghama) in [#965](https://github.com/mark3labs/mcp-go/pull/965)
- fix(transport): drain stdio subprocess stderr to avoid pipe-full deadlock by [@GerardGao](https://github.com/GerardGao) in [#963](https://github.com/mark3labs/mcp-go/pull/963)
- chore(server): move httptest helpers to server/servertest by [@SamuelMolero26](https://github.com/SamuelMolero26) in [#966](https://github.com/mark3labs/mcp-go/pull/966)
- fix: don't fire connection-lost handler on intentional SSE close by [@serhiizghama](https://github.com/serhiizghama) in [#962](https://github.com/mark3labs/mcp-go/pull/962)
- feat(client): add context-aware task polling helper by [@Whxuan0701](https://github.com/Whxuan0701) in [#954](https://github.com/mark3labs/mcp-go/pull/954)

## New Contributors

- [@serhiizghama](https://github.com/serhiizghama) made their first contribution in [#958](https://github.com/mark3labs/mcp-go/pull/958)
- [@GerardGao](https://github.com/GerardGao) made their first contribution in [#964](https://github.com/mark3labs/mcp-go/pull/964)
- [@SamuelMolero26](https://github.com/SamuelMolero26) made their first contribution in [#966](https://github.com/mark3labs/mcp-go/pull/966)
- [@Whxuan0701](https://github.com/Whxuan0701) made their first contribution in [#954](https://github.com/mark3labs/mcp-go/pull/954)

**Full Changelog**: [`v0.58.0...v1.0.0`](https://github.com/mark3labs/mcp-go/compare/v0.58.0...v1.0.0)