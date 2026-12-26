#!/usr/bin/env node
// Stands in for bin/mesh in scripts/agent-demo.sh, with the fake mesh. The
// process of the first node holds all nodes. A process that joins only keeps a
// connection to it, and when it dies, its node is killed.
//
// With DOUBLE_BOOKING=1 a killed node leaves a second booking behind.

import { readFileSync } from 'node:fs';
import { connect, createServer } from 'node:net';

import { FakeMesh } from './fake-mesh.mjs';

const [command, ...args] = process.argv.slice(2);
const option = (name) => args[args.indexOf(`--${name}`) + 1];
const config = readFileSync(option('config'), 'utf8');
const port = (name) => Number(new RegExp(`${name}: 127\\.0\\.0\\.1:(\\d+)`).exec(config)[1]);
const node = [/name: ([\w-]+)/.exec(config)[1], port('proxy'), port('control')];

const bookAgain = (url) => fetch(`${url}/bookings/`, { method: 'POST', body: '{"flight":"MX1","passenger":"Eve"}' });

if (command === 'run') {
  const mesh = new FakeMesh();
  await mesh.addNode(...node);
  createServer((socket) => {
    socket.on('error', () => {});
    socket.once('data', async (data) => {
      const joined = await mesh.addNode(...JSON.parse(data));
      socket.on('close', () => {
        mesh.kill(joined);
        if (process.env.DOUBLE_BOOKING) void bookAgain(mesh.nodes[0].url);
      });
    });
  }).listen(port('peer'), '127.0.0.1');
}
if (command === 'join') {
  const [host, peer] = option('server').split(':');
  connect(Number(peer), host).write(JSON.stringify(node));
}
