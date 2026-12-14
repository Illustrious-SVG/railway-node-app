const http = require('http');
const net = require('net');
const dgram = require('dgram');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8080;
const UUID = (process.env.UUID || crypto.randomUUID()).toLowerCase();
const UUID_BYTES = Buffer.from(UUID.replace(/-/g, ''), 'hex');

// Node domains for /sub; filled in after deployment (or via env).
const NODES = [
  { name: '美国加利福尼亚机房', host: process.env.NODE_US || 'railway-node-app-production-2fe261c3.up.railway.app' },
  { name: '新加坡机房', host: process.env.NODE_SG || 'shimmering-delight-production-db85fcbc.up.railway.app' },
];

function subContent(reqHost) {
  const nodes = NODES.filter(n => n.host);
  const list = nodes.length ? nodes : [{ name: '节点', host: reqHost }];
  const links = list.map(n =>
    `vless://${UUID}@${n.host}:443?encryption=none&security=tls&sni=${n.host}&type=ws&host=${n.host}&path=%2Fws#${encodeURIComponent(n.name)}`
  );
  return Buffer.from(links.join('\n')).toString('base64');
}


function clashContent() {
  const nodes = NODES.filter(n => n.host);
  const proxy = n => [
    `  - name: "${n.name}"`,
    '    type: vless',
    `    server: ${n.host}`,
    '    port: 443',
    `    uuid: ${UUID}`,
    '    network: ws',
    '    tls: true',
    `    servername: ${n.host}`,
    '    udp: true',
    '    ws-opts:',
    '      path: /ws',
    '      headers:',
    `        Host: ${n.host}`,
  ].join('\n');
  return [
    'mixed-port: 7890',
    'allow-lan: false',
    'mode: rule',
    'log-level: info',
    'ipv6: false',
    'dns:',
    '  enable: true',
    '  ipv6: false',
    '  enhanced-mode: fake-ip',
    '  fake-ip-range: 198.18.0.1/16',
    '  nameserver:',
    '    - https://8.8.8.8/dns-query#节点选择',
    '    - https://1.1.1.1/dns-query#节点选择',
    '  default-nameserver: [223.5.5.5]',
    '  proxy-server-nameserver: [223.5.5.5, 119.29.29.29]',
    'proxies:',
    ...nodes.map(proxy),
    'proxy-groups:',
    '  - name: 节点选择',
    '    type: select',
    `    proxies: [${nodes.map(n => '"' + n.name + '"').join(', ')}, DIRECT]`,
    'rules:',
    '  - MATCH,节点选择',
    '',
  ].join('\n');
}

const server = http.createServer((req, res) => {
  const url = (req.url || '/').split('?')[0];
  if (url === '/') {
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    res.end('ok');
  } else if (url === '/clash') {
    res.writeHead(200, { 'Content-Type': 'text/yaml; charset=utf-8' });
    res.end(clashContent());
  } else if (url === '/sub') {
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    res.end(subContent(req.headers.host || ''));
  } else {
    res.writeHead(404, { 'Content-Type': 'text/plain' });
    res.end('not found');
  }
});

const wss = new WebSocketServer({ noServer: true });

server.on('upgrade', (req, socket, head) => {
  const url = (req.url || '').split('?')[0];
  if (url === '/ws') {
    wss.handleUpgrade(req, socket, head, ws => wss.emit('connection', ws, req));
  } else {
    socket.destroy();
  }
});

wss.on('connection', ws => {
  let headerParsed = false;
  let tcp = null;
  let udp = null;
  let udpTarget = null;
  let pending = [];

  ws.on('message', data => {
    const buf = Buffer.isBuffer(data) ? data : Buffer.from(data);
    if (!headerParsed) {
      try {
        if (buf.length < 18) throw new Error('short');
        const version = buf[0];
        const uuid = buf.subarray(1, 17);
        if (!uuid.equals(UUID_BYTES)) throw new Error('uuid');
        const addonLen = buf[17];
        let off = 18 + addonLen;
        const cmd = buf[off]; off += 1;
        const port = buf.readUInt16BE(off); off += 2;
        const addrType = buf[off]; off += 1;
        let host;
        if (addrType === 1) {
          host = Array.from(buf.subarray(off, off + 4)).join('.'); off += 4;
        } else if (addrType === 2) {
          const len = buf[off]; off += 1;
          host = buf.subarray(off, off + len).toString(); off += len;
        } else if (addrType === 3) {
          const parts = [];
          for (let i = 0; i < 8; i++) parts.push(buf.readUInt16BE(off + i * 2).toString(16));
          host = parts.join(':'); off += 16;
        } else throw new Error('addrType');
        const payload = buf.subarray(off);
        headerParsed = true;
        ws.send(Buffer.from([version, 0]));

        if (cmd === 1) {
          tcp = net.connect(port, host, () => {
            for (const p of pending) tcp.write(p);
            pending = [];
            if (payload.length) tcp.write(payload);
          });
          tcp.on('data', d => { if (ws.readyState === 1) ws.send(d); });
          tcp.on('error', () => ws.close());
          tcp.on('close', () => ws.close());
        } else if (cmd === 2) {
          udp = dgram.createSocket(host.includes(':') ? 'udp6' : 'udp4');
          udpTarget = { host, port };
          udp.on('message', msg => {
            const len = Buffer.alloc(2);
            len.writeUInt16BE(msg.length);
            if (ws.readyState === 1) ws.send(Buffer.concat([len, msg]));
          });
          udp.on('error', () => ws.close());
          if (payload.length) handleUdp(payload);
        } else throw new Error('cmd');
      } catch (e) {
        ws.close();
      }
      return;
    }
    if (tcp) {
      if (tcp.writable) tcp.write(buf); else pending.push(buf);
    } else if (udp) {
      handleUdp(buf);
    }
  });

  function handleUdp(buf) {
    let off = 0;
    while (off + 2 <= buf.length) {
      const len = buf.readUInt16BE(off); off += 2;
      if (off + len > buf.length) break;
      udp.send(buf.subarray(off, off + len), udpTarget.port, udpTarget.host);
      off += len;
    }
  }

  ws.on('close', () => { if (tcp) tcp.destroy(); if (udp) udp.close(); });
  ws.on('error', () => { if (tcp) tcp.destroy(); if (udp) udp.close(); });
});

server.listen(PORT, () => console.log(`listening on ${PORT}`));
