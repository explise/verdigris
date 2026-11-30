const http = require('node:http');
const fs = require('node:fs');
const path = require('node:path');

const [gateway, minioPort, directory] = process.argv.slice(2);
const file = (name) => path.join(directory, name);
// Only the victim routes through this bridge. Forward its original Host header
// so MinIO can verify the AWS signature, including conditional write headers.
const server = http.createServer((request, response) => {
  const pathname = new URL(request.url, 'http://fixture').pathname;
  if (request.method === 'PUT' && pathname === '/verdigris/logs/_metadata/manifest.json' &&
      fs.existsSync(file('arm'))) {
    fs.writeFileSync(file('hit'), JSON.stringify({
      pathname, conditional: Boolean(request.headers['if-match'] || request.headers['if-none-match']),
    }));
    // Hold this request before forwarding it. The driver kills the writer;
    // the request disappears with its connection. Its Parquet PUT has returned.
    request.resume();
    return;
  }
  const upstream = http.request({
    host: '127.0.0.1', port: minioPort, method: request.method,
    path: request.url, headers: request.headers,
  }, (reply) => {
    response.writeHead(reply.statusCode, reply.headers);
    reply.pipe(response);
  });
  upstream.on('error', () => response.destroy());
  response.on('close', () => { if (!response.writableFinished) upstream.destroy(); });
  request.pipe(upstream);
});
server.listen(0, gateway, () => {
  fs.writeFileSync(file('proxy-port'), String(server.address().port));
});
