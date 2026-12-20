# Contributing

Contributions and bug reports are welcome.

## Local development

```bash
npm install
npm run typecheck
npm run build
npm run smoke
```

`npm run smoke` connects to Hyperliquid mainnet with no API keys and checks real live events.

## Guidelines

- Keep runtime dependencies minimal (`@siebly/hyperliquid-api` only) and reuse its exported TypeScript types such as `WebsocketMessageEvent` and `WebsocketSubscription`.
- Let the SDK handle transport and endpoints: no hardcoded URLs or raw HTTP calls.
- Keep NDJSON output stable, as people pipe it into scripts.
- Run `npm run typecheck && npm run build && npm run smoke` before opening a pull request.
