// Inside the existing metrics wrapper. Only the loopback Verdaccio is reachable.
// Never replay a write, a credentialed request, or a response already started.
function metadataFront(http, port) {
  const limit = 2 * 1024 * 1024;
  let active = 0;
  const clean = headers => {
    const copy = { ...headers };
    const extra = (headers.connection || '').toLowerCase().split(',');
    for (const key of [...extra, 'connection', 'keep-alive', 'proxy-connection',
      'transfer-encoding', 'te', 'trailer', 'upgrade', 'proxy-authorization']) {
      delete copy[key.trim()];
    }
    return copy;
  };
  return http.createServer((req, res) => {
    if (!req.url.startsWith('/') || req.url.startsWith('//')) {
      res.writeHead(400).end();
      return;
    }
    const h = req.headers;
    const eligible = active < 32 && req.method === 'GET' &&
      !['authorization','proxy-authorization','cookie','range','content-length',
        'transfer-encoding','expect'].some(k => k in h) &&
      /^\/(?:@[a-z0-9_.-]+(?:%2f|\/))?[a-z0-9][a-z0-9_.-]*\/?$/i.test(req.url);
    const headers = clean(h);
    if (eligible) {
      active++;
      res.once('close', () => { active--; });
      headers['accept-encoding'] = 'identity';
    }
    let upstream;
    req.on("error", () => { upstream?.destroy(); res.destroy(); });
    res.on("error", () => upstream?.destroy());
    res.once('close', () => { if (!res.writableFinished) upstream?.destroy(); });
    const start = Date.now();
    function attempt(first) {
      let done = false;
      function fail() {
        if (done || res.destroyed) return;
        done = true;
        if (!res.headersSent && eligible && first && Date.now() - start < 20000) {
          console.log('[package-mirror] npm metadata retry=1');
          attempt(false);
        } else if (!res.headersSent) {
          res.writeHead(502, {'cache-control':'no-store'}).end();
        } else {
          res.destroy();
        }
      }
      const out = http.request({ hostname:'127.0.0.1', port, path:req.url,
        method:req.method, headers, agent:false });
      upstream = out;
      out.once('error', fail);
      if (eligible) {
        const timer = setTimeout(() => out.destroy(new Error('metadata deadline')),
          Math.max(1, 50000 - (Date.now() - start)));
        out.once('close', () => clearTimeout(timer));
      }
      out.once('response', incoming => {
        if (done || res.destroyed) { incoming.destroy(); return; }
        const status = incoming.statusCode;
        const responseHeaders = clean(incoming.headers);
        incoming.once('error', fail);
        incoming.once('aborted', fail);
        if (eligible && first && [502,503,504].includes(status) &&
            !responseHeaders['retry-after'] && Date.now() - start < 20000) {
          fail();
          incoming.destroy();
          return;
        }
        if (!eligible || status !== 200 || Number(responseHeaders['content-length']) > limit ||
            responseHeaders['content-encoding'] ||
            !/json/i.test(responseHeaders['content-type'] || '')) {
          res.writeHead(status, responseHeaders);
          incoming.pipe(res);
          return;
        }
        let chunks = [], size = 0;
        incoming.on('data', chunk => {
          if (done || res.destroyed) return;
          size += chunk.length;
          chunks.push(chunk);
          if (size > limit) {
            incoming.pause();
            incoming.removeAllListeners('data');
            res.writeHead(status, responseHeaders);
            for (const part of chunks) res.write(part);
            chunks = [];
            incoming.pipe(res);
          }
        });
        incoming.once('end', () => {
          if (res.headersSent || done || res.destroyed) return;
          if (!incoming.complete) { fail(); return; }
          const body = Buffer.concat(chunks, size);
          try { JSON.parse(body.toString('utf8')); } catch { fail(); return; }
          done = true;
          res.writeHead(status, responseHeaders);
          res.end(body);
        });
      });
      if (eligible) out.end();
      else req.pipe(out);
    }
    attempt(true);
  });
}
