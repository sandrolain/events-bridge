// The Node.js function of the example.
import { createServer } from 'node:http';

// Edit, commit and push to deploy a new version.
const version = 'v1';

async function handle(request, response) {
  const url = new URL(request.url, 'http://function');
  if (request.method !== 'POST' || url.pathname !== '/') {
    response.writeHead(404).end();
    return;
  }
  // Eb-Metadata is a JSON object. For an HTTP event it has the method and path of the request.
  const metadata = JSON.parse(request.headers['eb-metadata'] ?? '{}');
  const chunks = [];
  for await (const chunk of request) chunks.push(chunk);
  const data = Buffer.concat(chunks); // the event data
  const name = url.searchParams.get('name') || 'world';
  // The answer becomes the new event data.
  const greeting = `Hello ${name} from Node ${version} (${metadata.method} ${metadata.path}). Data: `;
  response.end(Buffer.concat([Buffer.from(greeting), data, Buffer.from('\n')]));
}

const server = createServer((request, response) => {
  // Without this, one interrupted request would end the process and every other request.
  handle(request, response).catch((error) => {
    console.error(error.message);
    if (!response.headersSent) response.writeHead(500);
    response.end();
  });
});

server.listen(process.env.SOCKET);

// The process is PID 1, which ignores SIGTERM unless it handles it.
// close() finishes the running requests, then the process ends.
process.once('SIGTERM', () => server.close());
