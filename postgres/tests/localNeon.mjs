// Only for the disposable PostgreSQL integration suite. Exercise the Neon
// WebSocket driver locally without using a hosted branch or external credentials.
import { neonConfig } from '@neondatabase/serverless';
import { connect } from 'node:net';
const url = new URL(process.env.QUEUE_TEST_NEON_URL);
if (url.hostname !== '127.0.0.1' || !url.port || url.protocol !== 'postgres:')
	throw Error('Expected disposable loopback Postgres');
const path = '/' + crypto.randomUUID();
const server = Bun.serve({
	hostname: '127.0.0.1',
	port: 0,
	fetch(req, server) {
		if (new URL(req.url).pathname === path && server.upgrade(req)) return;
		return new Response(null, { status: 404 });
	},
	websocket: {
		open(ws) {
			const db = connect(Number(url.port), '127.0.0.1');
			ws.data = db;
			db.on('data', (chunk) => ws.send(chunk));
			db.on('error', () => ws.close());
			db.on('close', () => ws.close());
		},
		message(ws, data) {
			ws.data.write(data);
		},
		close(ws) {
			ws.data.destroy();
		}
	}
});
server.unref();
neonConfig.pipelineConnect = false;
neonConfig.useSecureWebSocket = false;
neonConfig.wsProxy = () => '127.0.0.1:' + server.port + path;
