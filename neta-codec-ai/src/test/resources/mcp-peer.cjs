// Test-only peer. Resolve the official SDK through NODE_PATH.
const {Server} = require('@modelcontextprotocol/sdk/server/index.js');
const {StdioServerTransport} = require('@modelcontextprotocol/sdk/server/stdio.js');
const {ListToolsRequestSchema} = require('@modelcontextprotocol/sdk/types.js');
const server = new Server({name: 'neta-test', version: '1'}, {capabilities: {tools: {}}});
server.setRequestHandler(ListToolsRequestSchema, async () => {
    await server.ping();
    return {tools: [{name: 'echo', inputSchema: {type: 'object'}}]};
});
server.connect(new StdioServerTransport()).catch(error => {
    console.error(error);
    process.exitCode = 1;
});
