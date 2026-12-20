import { createServer } from "node:http";
import { pathToFileURL } from "node:url";
import { join, resolve } from "node:path";

async function loadBoardModules() {
  const overrideDir = process.env.TASKSTORE_BOARD_PKG_DIR;
  if (overrideDir) {
    const base = resolve(overrideDir);
    const mainMod = await import(pathToFileURL(join(base, "dist/index.node.mjs")).href);
    const localMod = await import(pathToFileURL(join(base, "dist/backend-local.mjs")).href);
    return { board: mainMod.board, local: localMod.local };
  }
  const [mainMod, localMod] = await Promise.all([
    import("@vercel/board"),
    import("@vercel/board/backend-local"),
  ]);
  return { board: mainMod.board, local: localMod.local };
}

const { board, local } = await loadBoardModules();

const token = process.env.BOARD_TEST_TOKEN || "taskstore-local-e2e-token";
const cfClientId = process.env.BOARD_TEST_CF_ACCESS_CLIENT_ID || "";
const cfClientSecret = process.env.BOARD_TEST_CF_ACCESS_CLIENT_SECRET || "";
const mount = "/api/board";

const backend = local({ memory: true });
let origin = "";

const team = board({
  backend,
  basePath: mount,
  authenticate(request) {
    const auth = request.headers.get("authorization");
    if (auth !== `Bearer ${token}`) {
      return new Response(
        JSON.stringify({ error: { code: "unauthorized", message: "invalid bearer token" } }),
        { status: 401, headers: { "content-type": "application/json" } },
      );
    }
    return { id: "vercel:user:operator", kind: "person", handle: "operator" };
  },
});

const server = createServer(async (req, res) => {
  try {
    if (cfClientId !== "") {
      if (
        req.headers["cf-access-client-id"] !== cfClientId ||
        req.headers["cf-access-client-secret"] !== cfClientSecret
      ) {
        res.writeHead(403, { "content-type": "application/json" });
        res.end(
          JSON.stringify({
            error: { code: "forbidden", message: "missing or invalid cf access headers" },
          }),
        );
        return;
      }
    }

    const method = req.method || "GET";
    const headers = new Headers();
    for (const [k, v] of Object.entries(req.headers)) {
      if (v === undefined) continue;
      if (Array.isArray(v)) {
        for (const item of v) headers.append(k, item);
      } else {
        headers.set(k, v);
      }
    }

    let body;
    if (method !== "GET" && method !== "HEAD") {
      const chunks = [];
      for await (const chunk of req) chunks.push(chunk);
      body = Buffer.concat(chunks);
    }

    const webReq = new Request(origin + (req.url || "/"), {
      method,
      headers,
      body,
    });
    const webRes = await team.fetch(webReq);

    const outHeaders = {};
    webRes.headers.forEach((value, key) => {
      outHeaders[key] = value;
    });
    res.writeHead(webRes.status, outHeaders);
    const buf = Buffer.from(await webRes.arrayBuffer());
    res.end(buf);
  } catch (err) {
    res.writeHead(500, { "content-type": "application/json" });
    res.end(
      JSON.stringify({
        error: { code: "internal", message: err instanceof Error ? err.message : String(err) },
      }),
    );
  }
});

await new Promise((resolveListen, rejectListen) => {
  server.once("error", rejectListen);
  server.listen(0, "127.0.0.1", resolveListen);
});

const addr = server.address();
origin = `http://127.0.0.1:${addr.port}`;
const url = `${origin}${mount}`;

process.stdout.write(JSON.stringify({ url, token }) + "\n");

const shutdown = async () => {
  server.close();
  if (typeof backend.close === "function") {
    try {
      await backend.close();
    } catch {
      // ignore close errors on exit
    }
  }
  process.exit(0);
};

process.on("SIGTERM", shutdown);
process.on("SIGINT", shutdown);
