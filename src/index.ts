import type { Client, RequestPermissionRequest, InitializeRequest, SessionNotification, RequestPermissionResponse, InitializeResponse, NewSessionRequest, NewSessionResponse, PromptRequest, PromptResponse } from '@agentclientprotocol/sdk'
import { ndJsonStream, PROTOCOL_VERSION, ClientSideConnection } from '@agentclientprotocol/sdk'
import { spawn } from 'node:child_process'
import readline from 'node:readline/promises'
import { Readable, Writable } from 'node:stream'

class MyAcpClient implements Client {
    async sessionUpdate(params: SessionNotification): Promise<void> {
        const update = params.update
        switch (update.sessionUpdate) {
            case "agent_message_chunk": {
                switch (update.content.type) {
                    case "text": {
                        process.stdout.write(update.content.text)
                        break
                    }
                }
                break
            }
        }
    }
    async requestPermission(params: RequestPermissionRequest): Promise<RequestPermissionResponse> {
        const option = params.options[0]
        if (!option) {
            return {
                outcome: {
                    outcome: "cancelled",
                }
            }
        }
        return {
            outcome: {
                outcome: "selected",
                optionId: option.optionId
            }
        }
    }
}

const agentProcess = spawn("gemini", ["--acp"], {
    cwd: process.cwd(),
    stdio: ["pipe", "pipe", "inherit"]
})

agentProcess

const stream = ndJsonStream(
    Writable.toWeb(agentProcess.stdin),
    Readable.toWeb(agentProcess.stdout) as unknown as ReadableStream<Uint8Array>
)

const connection = new ClientSideConnection(() => new MyAcpClient(), stream)

const initParams: InitializeRequest = {
    protocolVersion: PROTOCOL_VERSION,
    clientCapabilities: {},
    clientInfo: {
        name: "acpclient",
        title: "ACP Client",
        version: "0.1.0",
    }
}

const init: InitializeResponse = await connection.initialize(initParams);

console.log("agent init", init.agentInfo ? init.agentInfo : null)

const sessionParams: NewSessionRequest = {
    cwd: process.cwd(),
    mcpServers: [],
}

const session: NewSessionResponse = await connection.newSession(sessionParams)

console.log("new session", session.sessionId)

const rl = readline.createInterface({
    input: process.stdin,
    output: process.stdout
})

try {
    while (true) {
        const text = await rl.question("> ")
        if (text.trim() === "/exit" || text.trim() === "/quit") {
            break
        }
        if (!text.trim()) {
            continue
        }
        const promptParams: PromptRequest = {
            sessionId: session.sessionId,
            prompt: [
                {
                    type: "text",
                    text: text,
                }
            ]
        }
        await connection.prompt(promptParams)
    }

} finally {
    agentProcess.kill()
}

