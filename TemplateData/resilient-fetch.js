// Makes large downloads survive flaky connections.
// Why: Unity's loader never retries. If the .wasm download drops, it starts the game without it and players see
// abort("both async and sync fetching of the wasm failed") (reported from a phone, 2026-12-03).

/**
 * Wraps window.fetch so guarded GET downloads retry and resume from the last received byte.
 * @param {(url: string) => boolean} isGuarded which URLs to protect; everything else uses the normal fetch
 * @param {() => void} onGiveUp called when a download fails for good, so the page can offer a reload
 */
function installResilientFetch(isGuarded, onGiveUp) {
  const MAX_FAILURES = 6;      // in a row without receiving new bytes (~30 s of waiting)
  const STALL_MS = 20000;      // phones can keep a dead connection "open" forever; treat silence as a failure
  const nativeFetch = window.fetch.bind(window);

  window.fetch = (input, init = {}) => {
    const url = typeof input === "string" ? input : input.url;
    const isGet = !init.method || init.method === "GET";
    return isGet && isGuarded(url) ? download(url, init) : nativeFetch(input, init);
  };

  /** Rejects (and aborts the request) when the promise takes longer than STALL_MS. */
  function orStall(promise, abort) {
    let timer;
    const stall = new Promise((_, reject) => {
      timer = setTimeout(() => { reject(new Error("download stalled")); abort.abort(); }, STALL_MS);
    });
    return Promise.race([promise, stall]).finally(() => clearTimeout(timer));
  }

  const versionOf = (res) => res.headers.get("ETag") || res.headers.get("Last-Modified");

  async function download(url, init) {
    let failures = 0, received = 0, skip = 0, version = null;
    let abort, reader;

    async function failed(error) {
      failures++;
      console.warn(`[download] ${url} failed at byte ${received} (${failures}/${MAX_FAILURES}): ${error.message}`);
      if (error.fatal || failures >= MAX_FAILURES) { onGiveUp(); throw error; }
      await new Promise((r) => setTimeout(r, Math.min(1000 * 2 ** (failures - 1), 8000)));
    }

    /** Opens the download at the current offset, retrying until it answers. */
    async function connect() {
      for (;;) {
        try {
          abort = new AbortController();
          const options = { ...init, signal: abort.signal };
          if (received > 0) {
            // Fresh headers: cache validators (If-Modified-Since) could answer 304 with no body.
            options.headers = { Range: `bytes=${received}-` };
            options.cache = "no-store";
          }
          const res = await orStall(nativeFetch(url, options), abort);
          if (res.status >= 500 || res.status === 429) throw new Error(`HTTP ${res.status}`);
          if (received > 0) checkResumed(res);
          return res;
        } catch (error) {
          await failed(error);
        }
      }
    }

    /** A resumed answer must be the same file; mixing two published versions would corrupt it. */
    function checkResumed(res) {
      const sameFile = versionOf(res) === version;
      if (!sameFile || (res.status !== 206 && res.status !== 200)) {
        throw Object.assign(new Error(`cannot resume (HTTP ${res.status})`), { fatal: true });
      }
      skip = res.status === 200 ? received : 0; // server without Range support resends everything
    }

    const first = await connect();
    // Compressed by the server: byte offsets wouldn't match the decoded stream, so it can't be resumed.
    if (first.status !== 200 || !first.body || first.headers.get("Content-Encoding")) return first;

    version = versionOf(first);
    const expected = Number(first.headers.get("Content-Length"));
    reader = first.body.getReader();

    const body = new ReadableStream({
      async pull(controller) {
        for (;;) {
          try {
            const { done, value } = await orStall(reader.read(), abort);
            if (done) {
              if (expected && received < expected) throw new Error("connection closed early");
              return controller.close();
            }
            const chunk = value.subarray(Math.min(skip, value.length));
            skip -= value.length - chunk.length;
            if (chunk.length === 0) continue;
            received += chunk.length;
            failures = 0; // only new bytes count as progress
            return controller.enqueue(chunk);
          } catch (error) {
            await failed(error);
            reader = (await connect()).body.getReader();
          }
        }
      },
      cancel() { abort.abort(); },
    });
    return new Response(body, { status: first.status, statusText: first.statusText, headers: first.headers });
  }
}
