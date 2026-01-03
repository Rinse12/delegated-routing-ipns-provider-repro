# Delegated Routing + IPNS Resolve Repro

This repro spins up:
- a local delegated routing HTTP server that only serves `/routing/v1/providers/*`
- a provider Helia node that can return a valid IPNS record via libp2p fetch
- a resolver Helia node configured like `plebbit-js` (delegated routers only, no `/ipns` endpoints)

The resolver attempts to resolve IPNS without dialing the provider. The delegated router would know about the provider, but the IPNS pubsub router does not query `/providers`, so no connection is made.

## Setup

```bash
npm install
```

## Run

```bash
npm run start
```

## What to look for

- Two IPNS resolve attempts both fail with `RecordNotFoundError`.
- No `/routing/v1/providers/*` requests are made (provider query count stays 0).
- The resolver shows `connections after resolve attempt: 0`.

## Notes

- The delegated router keeps provider announcements for 24 hours (in-memory TTL).
- The router intentionally does **not** implement `/ipns` endpoints, only `/providers`.
- The router binds a random high port by default; set `DELEGATED_ROUTER_PORT` to override.
