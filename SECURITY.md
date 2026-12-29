# Security Policy

## Reporting a vulnerability

If you discover a security issue in `hyperliquid-ws-stream`, please open a private security advisory on GitHub or report it responsibly before disclosing details publicly.

## Operational security guidance

- This tool streams public Hyperliquid market data and, optionally, public account data by address. It is read-only, needs zero API keys and never reads a private key.
- If you extend it with authenticated requests or trading, use a dedicated Hyperliquid API wallet (agent wallet) instead of your main wallet key, and grant only the minimum permissions needed for the required capabilities.
- When the same process also uses centralised exchange API keys, always enforce strict IP whitelists and grant only the minimum permissions needed.
- Keep keys in environment variables or a secrets manager, never in source control or NDJSON logs.
