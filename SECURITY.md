# Security Checklist

## File permissions (verify with `ls -la`)
- `.env`                → 600 (owner read/write only)
- `vault/vault-keys.json` → 600
- `vault/secrets.json`  → 600 (if it exists)

## What lives where
| Secret | Location | NOT in |
|--------|----------|--------|
| Upstox access token | Vault `secret/ravion/brokers` | `.env` |
| Flattrade API key/secret | Vault `secret/ravion/brokers` | `.env` |
| Flattrade password/TOTP | Vault `secret/ravion/brokers` | `.env` |
| Infra passwords (CH/Valkey/PG) | `.env` + Vault | Hardcoded in code |
| Vault root token | `.env` (bootstrap only) | Git |
| Vault unseal key | `vault/vault-keys.json` | `.env` |

## Network exposure
- All infra ports bound to `127.0.0.1` — not reachable from internet
- Services communicate via Docker internal network `ravion-v2`
- Only the frontend/api-gateway will ever need an external port

## Bringing up infra
```bash
make up-infra   # Redpanda, ClickHouse, Valkey, Postgres, Vault
make health     # verify all healthy
```

## Never commit
- `.env` or `.env.*` (except `.env.template`)
- `vault/vault-keys.json`
- `vault/secrets.json`
- Any `*.token` or `*.secret` files
