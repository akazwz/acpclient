import type { Client, RequestPermissionRequest, InitializeRequest, SessionNotification, RequestPermissionResponse, InitializeResponse, NewSessionRequest, NewSessionResponse, PromptRequest, PromptResponse } from '@agentclientprotocol/sdk'
import { ndJsonStream, PROTOCOL_VERSION, ClientSideConnection } from '@agentclientprotocol/sdk'
import { Command, InvalidArgumentError } from 'commander'
import { spawn, type ChildProcessByStdio } from 'node:child_process'
import { resolve } from 'node:path'
import readline from 'node:readline/promises'
import { Readable, Writable } from 'node:stream'

class MyAcpClient implements Client {
    private didWriteAgentMessage = false

    consumeDidWriteAgentMessage(): boolean {
        const didWriteAgentMessage = this.didWriteAgentMessage
        this.didWriteAgentMessage = false
        return didWriteAgentMessage
    }

    async sessionUpdate(params: SessionNotification): Promise<void> {
        const update = params.update
        switch (update.sessionUpdate) {
            case "agent_message_chunk": {
                switch (update.content.type) {
                    case "text": {
                        this.didWriteAgentMessage = true
                        process.stdout.write(update.content.text)
                        break
                    }
                    default: {
                        this.didWriteAgentMessage = true
                        process.stdout.write(`\n[${update.content.type}]\n`)
                        break
                    }
                }
                break
            }
            case "tool_call": {
                const status = update.status ? ` ${update.status}` : ""
                const kind = update.kind ? ` ${update.kind}` : ""
                process.stdout.write(`\n[tool${kind}${status}] ${update.title}\n`)
                break
            }
            case "tool_call_update": {
                const status = update.status ? ` ${update.status}` : ""
                process.stdout.write(`\n[tool${status}] ${update.toolCallId}\n`)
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

type AgentProcess = ChildProcessByStdio<Writable, Readable, null>

type ChatOptions = {
    agent: string
    agentArg: string[]
    cwd: string
    shutdownTimeoutMs: number
}

function parsePositiveInteger(value: string): number {
    const parsed = Number.parseInt(value, 10)
    if (!Number.isInteger(parsed) || parsed <= 0) {
        throw new InvalidArgumentError("must be a positive integer")
    }
    return parsed
}

function isReadlineClosedError(error: unknown): boolean {
    return error instanceof Error && error.message === "readline was closed"
}

async function question(rl: readline.Interface, query: string): Promise<string | null> {
    try {
        return await rl.question(query)
    } catch (error) {
        if (isReadlineClosedError(error)) {
            return null
        }
        throw error
    }
}

function waitForExit(childProcess: AgentProcess): Promise<void> {
    if (childProcess.exitCode !== null || childProcess.signalCode !== null) {
        return Promise.resolve()
    }

    return new Promise((resolve) => {
        childProcess.once("exit", () => resolve())
    })
}

async function stopAgent(childProcess: AgentProcess, shutdownTimeoutMs: number): Promise<void> {
    if (childProcess.stdin.writable) {
        childProcess.stdin.end()
    }

    if (childProcess.exitCode !== null || childProcess.signalCode !== null) {
        return
    }

    childProcess.kill("SIGTERM")

    const timeout = new Promise<void>((resolve) => {
        setTimeout(() => {
            if (childProcess.exitCode === null && childProcess.signalCode === null) {
                childProcess.kill("SIGKILL")
            }
            resolve()
        }, shutdownTimeoutMs).unref()
    })

    await Promise.race([waitForExit(childProcess), timeout])
}

async function runChat(options: ChatOptions): Promise<void> {
    const cwd = resolve(options.cwd)
    const agentProcess = spawn(options.agent, options.agentArg, {
        cwd,
        stdio: ["pipe", "pipe", "inherit"]
    })

    const stream = ndJsonStream(
        Writable.toWeb(agentProcess.stdin),
        Readable.toWeb(agentProcess.stdout) as unknown as ReadableStream<Uint8Array>
    )

    const client = new MyAcpClient()
    const connection = new ClientSideConnection(() => client, stream)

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
        cwd,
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
            const text = await question(rl, "> ")
            if (text === null) {
                break
            }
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
            const promptResponse: PromptResponse = await connection.prompt(promptParams)
            if (client.consumeDidWriteAgentMessage()) {
                process.stdout.write("\n")
            }
            if (promptResponse.stopReason !== "end_turn") {
                console.log(`[stopped: ${promptResponse.stopReason}]`)
            }
        }
    } finally {
        rl.close()

        if (init.agentCapabilities?.sessionCapabilities?.close) {
            await connection.closeSession({ sessionId: session.sessionId }).catch(() => undefined)
        }

        await stopAgent(agentProcess, options.shutdownTimeoutMs)
    }
}

const program = new Command()

program
    .name("acpclient")
    .description("ACP client CLI")
    .version("1.0.0")

program
    .command("chat", { isDefault: true })
    .description("Start an interactive ACP chat session")
    .option("-a, --agent <command>", "agent command to launch", "gemini")
    .option("--agent-arg <arg...>", "arguments passed to the agent command", ["--acp"])
    .option("-C, --cwd <path>", "working directory for the agent session", process.cwd())
    .option("--shutdown-timeout-ms <ms>", "milliseconds to wait before force killing the agent", parsePositiveInteger, 1000)
    .action(async (options: ChatOptions) => {
        try {
            await runChat(options)
        } catch (error) {
            if (error instanceof Error) {
                console.error(error.message)
            } else {
                console.error(error)
            }
            process.exitCode = 1
        }
    })

await program.parseAsync()
