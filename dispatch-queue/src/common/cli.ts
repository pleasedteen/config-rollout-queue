import { jsonClient } from './protocol.js';

/**
 * 通用调试客户端：
 *   node dist/common/cli.js <host:port> '<json request>'
 * 例：
 *   node dist/common/cli.js 127.0.0.1:7100 '{"op":"progress","node":"build-01"}'
 */
const [addr, payload] = process.argv.slice(2);
if (!addr || !payload) {
  console.error('用法: cli.js <host:port> \'<json request>\'');
  process.exit(2);
}
const [host, portText] = addr.split(':');
const client = jsonClient(host ?? '127.0.0.1', Number(portText));
try {
  const res = await client.request(JSON.parse(payload));
  console.log(JSON.stringify(res, null, 2));
} finally {
  client.close();
}
