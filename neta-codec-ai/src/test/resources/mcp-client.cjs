const {Client} = require('@modelcontextprotocol/sdk/client/index.js');
const {StreamableHTTPClientTransport} = require('@modelcontextprotocol/sdk/client/streamableHttp.js');
const assert = require('node:assert/strict');

async function run() {
    const client = new Client({name: 'sdk-client', version: '1'});
    try {
        await client.connect(new StreamableHTTPClientTransport(new URL(process.argv[2])));
        const result = await client.listTools();
        assert.equal(result.tools[0].name, 'echo');
    } finally {
        await client.close();
    }
}

run().catch(error => {
    console.error(error);
    process.exitCode = 1;
});
