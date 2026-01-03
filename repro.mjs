import http from "node:http";
import { setTimeout as delay } from "node:timers/promises";

if (Promise.withResolvers == null) {
  // Polyfill for deps that require Promise.withResolvers on Node < 22.
  Promise.withResolvers = () => {
    let resolve;
    let reject;
    const promise = new Promise((res, rej) => {
      resolve = res;
      reject = rej;
    });
    return { promise, resolve, reject };
  };
}

const { createHelia } = await import("helia");
const { ipns } = await import("@helia/ipns");
const { pubsub: createIpnsPubsubRouter } = await import("@helia/ipns/routing");
const { bitswap } = await import("@helia/block-brokers");
const { gossipsub } = await import("@libp2p/gossipsub");
const { identify } = await import("@libp2p/identify");
const { fetch: libp2pFetch } = await import("@libp2p/fetch");
const { MemoryBlockstore } = await import("blockstore-core");
const { createDelegatedRoutingV1HttpApiClient } = await import(
  "@helia/delegated-routing-v1-http-api-client"
);
const { createIPNSRecord, marshalIPNSRecord, multihashToIPNSRoutingKey } =
  await import("ipns");
const { generateKeyPair } = await import("@libp2p/crypto/keys");
const { peerIdFromPrivateKey } = await import("@libp2p/peer-id");
const { CID } = await import("multiformats/cid");
const Digest = await import("multiformats/hashes/digest");
const { sha256 } = await import("js-sha256");

const PROVIDER_TTL_MS = 24 * 60 * 60 * 1000;
const DEFAULT_ROUTER_PORT_MIN = 20000;
const DEFAULT_ROUTER_PORT_MAX = 60000;

function randomRouterPort() {
  return (
    Math.floor(
      Math.random() * (DEFAULT_ROUTER_PORT_MAX - DEFAULT_ROUTER_PORT_MIN + 1)
    ) + DEFAULT_ROUTER_PORT_MIN
  );
}

function uint8ArrayEquals(a, b) {
  if (a.length !== b.length) return false;
  for (let i = 0; i < a.length; i++) {
    if (a[i] !== b[i]) return false;
  }
  return true;
}

function binaryKeyToPubsubTopic(key) {
  const b64url = Buffer.from(key).toString("base64url");
  return `/record/${b64url}`;
}

function pubsubTopicToDhtKeyCid(pubsubTopic) {
  const stringToHash = `floodsub:${pubsubTopic}`;
  const bytes = new TextEncoder().encode(stringToHash);
  const hashBytes = sha256.array(bytes);
  const digest = Digest.create(0x12, new Uint8Array(hashBytes));
  return CID.create(1, 0x55, digest);
}

async function createDelegatedRouterServer({ port }) {
  const providersByCid = new Map();
  let providerQueryCount = 0;
  const server = http.createServer((req, res) => {
    const baseUrl = `http://${req.headers.host}`;
    const url = new URL(req.url ?? "/", baseUrl);

    if (
      req.method === "GET" &&
      url.pathname.startsWith("/routing/v1/providers/")
    ) {
      providerQueryCount += 1;
      const cidPart = url.pathname.slice("/routing/v1/providers/".length);
      const requestedCid = decodeURIComponent(cidPart);
      let normalizedCid;

      try {
        normalizedCid = CID.parse(requestedCid).toString();
      } catch {
        res.writeHead(422, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ Providers: [] }));
        return;
      }

      const entry = providersByCid.get(normalizedCid);
      if (!entry || entry.expiresAt <= Date.now()) {
        if (entry?.expiresAt <= Date.now()) {
          providersByCid.delete(normalizedCid);
        }
        console.log(`[router] GET ${url.pathname} -> 404`);
        res.writeHead(404, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ Providers: [] }));
        return;
      }

      console.log(`[router] GET ${url.pathname} -> 200 (1 provider)`);
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ Providers: [entry.peerRecord] }));
      return;
    }

    console.log(`[router] ${req.method} ${url.pathname} -> 404`);
    res.writeHead(404, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ message: "not found" }));
  });

  await new Promise((resolve, reject) => {
    const onError = (err) => {
      server.off("listening", resolve);
      reject(err);
    };
    server.once("error", onError);
    server.listen(port, "127.0.0.1", () => {
      server.off("error", onError);
      resolve();
    });
  });

  const address = server.address();
  const actualPort =
    typeof address === "object" && address ? address.port : port;

  return {
    server,
    url: `http://127.0.0.1:${actualPort}/`,
    getProviderQueryCount() {
      return providerQueryCount;
    },
    announceProvider(contentCid, peerRecord) {
      const normalizedCid = CID.parse(contentCid.toString()).toString();
      providersByCid.set(normalizedCid, {
        peerRecord,
        expiresAt: Date.now() + PROVIDER_TTL_MS,
      });
    },
  };
}

function getDelegatedRoutingFields(routers) {
  const routersObj = {};
  for (let i = 0; i < routers.length; i++) {
    const routingClient = createDelegatedRoutingV1HttpApiClient(routers[i]);
    const originalGetProviders = routingClient.getProviders.bind(routingClient);

    routingClient.getProviders = async function* (cid, options) {
      console.log(`[delegated client] getProviders(${cid.toString()})`);
      yield* originalGetProviders(cid, options);
    };

    routingClient.getIPNS = undefined;
    routingClient.getPeers = undefined;
    routingClient.putIPNS = undefined;

    routersObj[`delegatedRouting${i}`] = () => routingClient;
  }
  return routersObj;
}

async function createPlebbitLikeHelia({ listenAddrs, delegatedRouters }) {
  const services = {
    identify: identify(),
    pubsub: gossipsub(),
    fetch: libp2pFetch(),
  };

  if (delegatedRouters?.length) {
    Object.assign(services, getDelegatedRoutingFields(delegatedRouters));
  }

  const helia = await createHelia({
    libp2p: {
      addresses: { listen: listenAddrs },
      peerDiscovery: undefined,
      services,
    },
    blockstore: new MemoryBlockstore(),
    blockBrokers: [bitswap()],
    start: false,
  });

  return helia;
}

async function main() {
  const routerPort = Number.parseInt(
    process.env.DELEGATED_ROUTER_PORT ?? `${randomRouterPort()}`,
    10
  );
  const router = await createDelegatedRouterServer({ port: routerPort });
  console.log(`[router] listening on ${router.url}`);

  let provider;
  let resolver;

  try {
    const ipnsPrivateKey = await generateKeyPair("Ed25519");
    const ipnsPeerId = peerIdFromPrivateKey(ipnsPrivateKey);
    const ipnsName = ipnsPeerId.toString();

    const valueBytes = new TextEncoder().encode("ipns delegated routing repro");
    const valueDigest = Digest.create(
      0x12,
      new Uint8Array(sha256.array(valueBytes))
    );
    const valueCid = CID.create(1, 0x55, valueDigest);

    const ipnsRecord = await createIPNSRecord(
      ipnsPrivateKey,
      valueCid,
      0,
      60_000
    );
    const marshaledRecord = marshalIPNSRecord(ipnsRecord);
    const routingKey = multihashToIPNSRoutingKey(ipnsPeerId.multihash);
    const pubsubTopic = binaryKeyToPubsubTopic(routingKey);
    const contentCid = pubsubTopicToDhtKeyCid(pubsubTopic);

    provider = await createPlebbitLikeHelia({
      listenAddrs: ["/ip4/127.0.0.1/tcp/0"],
    });
    await provider.start();

    provider.libp2p.services.pubsub.subscribe(pubsubTopic);

    const fetchService = provider.libp2p.services.fetch;
    try {
      fetchService.registerLookupFunction("/ipns/", async (key) => {
        if (!uint8ArrayEquals(key, routingKey)) return undefined;
        console.log("[provider] fetch lookup hit for routing key");
        return marshaledRecord;
      });
    } catch (err) {
      console.log(
        "[provider] fetch lookup registration skipped",
        err?.message ?? err
      );
    }

    const providerAddrs = provider.libp2p
      .getMultiaddrs()
      .map((ma) => ma.toString());
    router.announceProvider(contentCid, {
      ID: provider.libp2p.peerId.toString(),
      Addrs: providerAddrs,
      Protocols: [],
    });

    console.log(`[provider] peerId ${provider.libp2p.peerId.toString()}`);
    console.log(`[provider] addrs ${providerAddrs.join(", ")}`);
    console.log(`[provider] ipns name ${ipnsName}`);
    console.log(`[provider] ipns pubsub topic ${pubsubTopic}`);
    console.log(`[provider] ipns routing cid ${contentCid.toString()}`);

    resolver = await createPlebbitLikeHelia({
      listenAddrs: [],
      delegatedRouters: [router.url],
    });
    await resolver.start();

    resolver.routing.routers = [resolver.routing.routers[0]];

    resolver.libp2p.addEventListener("peer:connect", (evt) => {
      console.log(`[resolver] peer:connect ${evt.detail.toString()}`);
    });
    resolver.libp2p.addEventListener("peer:disconnect", (evt) => {
      console.log(`[resolver] peer:disconnect ${evt.detail.toString()}`);
    });

    const ipnsPubsubRouter = createIpnsPubsubRouter(resolver);
    const resolverIpns = ipns(resolver, {
      routers: [ipnsPubsubRouter],
    });

    // Mirror the plebbit-js behavior (note: this does not mutate the resolver's router list).
    resolverIpns.routers = resolverIpns.routers.slice(1);

    for (let attempt = 1; attempt <= 2; attempt += 1) {
      console.log(
        `\n[resolver] attempting ipns resolve without dialing provider (attempt ${attempt})`
      );
      try {
        await resolverIpns.resolve(ipnsPeerId, {
          signal: AbortSignal.timeout(2000),
        });
        console.log("[resolver] unexpected success");
        break;
      } catch (err) {
        console.log("[resolver] resolve failed (expected)");
        console.log(`[resolver] error: ${err?.name ?? err}`);
      }
    }

    await delay(1500);
    const resolverConnections = resolver.libp2p.getConnections();
    console.log(
      `[resolver] connections after resolve attempt: ${resolverConnections.length}`
    );
    console.log(
      `[router] provider queries handled: ${router.getProviderQueryCount()}`
    );
  } finally {
    if (resolver) {
      try {
        await resolver.stop();
      } catch (err) {
        console.log("[resolver] stop error", err?.message ?? err);
      }
    }
    if (provider) {
      try {
        await provider.stop();
      } catch (err) {
        console.log("[provider] stop error", err?.message ?? err);
      }
    }
    await new Promise((resolve) => router.server.close(resolve));
  }
}

main().catch((err) => {
  console.error(err);
  process.exitCode = 1;
});
