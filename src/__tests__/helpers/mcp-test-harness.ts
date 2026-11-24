import { createServer } from "node:net";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { InMemoryTransport } from "@modelcontextprotocol/sdk/inMemory.js";
import type { CallToolResult } from "@modelcontextprotocol/sdk/types.js";
import type { McpAgentBridge } from "../../mcp/adapter.js";

/**
 * Public-surface MCP test harness.
 *
 * Uses only the SDK client + InMemoryTransport and the production
 * `McpAgentBridge.connect(transport)` / `close()` lifecycle. Tests never reach
 * the adapter's private MCP server and never need `as any` for tool calls.
 */
export interface McpTestHarness {
  client: Client;
  callTool(name: string, args?: Record<string, unknown>): Promise<CallToolResult>;
  textOf(result: CallToolResult): string | undefined;
  close(): Promise<void>;
}

type ClientOptions = NonNullable<ConstructorParameters<typeof Client>[1]>;

export interface McpTestHarnessOptions {
  clientName?: string;
  clientVersion?: string;
  clientOptions?: ClientOptions;
  /** Runs after the client is constructed and before `client.connect`, e.g. roots handlers. */
  configureClient?: (client: Client) => void;
}

function isCallToolResult(result: unknown): result is CallToolResult {
  return (
    typeof result === "object" &&
    result !== null &&
    "content" in result &&
    Array.isArray(result.content)
  );
}

export function textOf(result: CallToolResult): string | undefined {
  for (const entry of result.content) {
    if (entry.type === "text") return entry.text;
  }
  return undefined;
}

export async function createMcpTestHarness(
  bridge: McpAgentBridge,
  options: McpTestHarnessOptions = {},
): Promise<McpTestHarness> {
  const client = new Client(
    {
      name: options.clientName ?? "probe",
      version: options.clientVersion ?? "1.0.0",
    },
    options.clientOptions,
  );
  options.configureClient?.(client);
  const [clientTransport, serverTransport] = InMemoryTransport.createLinkedPair();
  await bridge.connect(serverTransport);
  await client.connect(clientTransport);

  return {
    client,
    callTool: async (name, args) => {
      const result = await client.callTool({ name, arguments: args });
      if (isCallToolResult(result)) return result;
      // Compatibility `toolResult` variant: not produced by these tools, but
      // keep the harness result union-safe without an unchecked cast.
      return {
        content: [{ type: "text" as const, text: "Tool returned a compatibility toolResult payload." }],
        isError: true,
      };
    },
    textOf,
    close: async () => {
      await client.close();
      await bridge.close();
    },
  };
}

/**
 * Reserve a loopback TCP port for an in-process registry.
 *
 * `RegistryServer` exposes no public port getter; tests bind a throwaway
 * listener on port 0, read the assigned port, and close it before the registry
 * starts. The small race is bounded to the test process and avoids reading the
 * server's private `httpServer`.
 */
export async function reserveTcpPort(): Promise<number> {
  const server = createServer();
  const reserved = Promise.withResolvers<number>();
  server.once("error", reserved.reject);
  server.listen(0, "127.0.0.1", () => {
    const address = server.address();
    const port = typeof address === "object" && address !== null ? address.port : 0;
    server.close(() => {
      if (port > 0) reserved.resolve(port);
      else reserved.reject(new Error("no TCP port assigned"));
    });
  });
  return reserved.promise;
}
