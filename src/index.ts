import type { Client, RequestPermissionRequest, InitializeRequest, SessionNotification, RequestPermissionResponse, InitializeResponse, NewSessionRequest, NewSessionResponse, PromptRequest, PromptResponse } from '@agentclientprotocol/sdk'
import { ndJsonStream, PROTOCOL_VERSION, ClientSideConnection } from '@agentclientprotocol/sdk'
import { Command, InvalidArgumentError } from 'commander'
import { spawn, type ChildProcessByStdio } from 'node:child_process'
import { dirname, resolve } from 'node:path'
import readline from 'node:readline/promises'
import { Readable, Writable } from 'node:stream'
import { fileURLToPath } from 'node:url'

class MyAcpClient implements Client {
    private didWriteAgentMessage = false
    private toolCalls = new Map<string, ToolCallDisplay>()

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
                const toolCall = {
                    title: update.title,
                    kind: update.kind,
                    locations: update.locations?.map((location) => location.path) ?? [],
                }
                this.toolCalls.set(update.toolCallId, toolCall)
                process.stdout.write(formatToolCall({
                    title: toolCall.title,
                    kind: toolCall.kind,
                    status: update.status,
                    locations: toolCall.locations,
                }))
                break
            }
            case "tool_call_update": {
                const toolCall = this.toolCalls.get(update.toolCallId)
                process.stdout.write(formatToolCall({
                    title: toolCall?.title ?? update.toolCallId,
                    kind: toolCall?.kind,
                    status: update.status,
                    locations: toolCall?.locations ?? [],
                }))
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

type ToolCallDisplay = {
    title: string
    kind: string | null | undefined
    locations: string[]
}

type ChatOptions = {
    agentProfile: AgentProfile
    agentCommand?: string
    agentArg?: string[]
    codexConfig?: string[]
    cwd: string
    shutdownTimeoutMs: number
}

type AgentProfile = "gemini" | "codex" | "custom"

type AgentCommand = {
    command: string
    args: string[]
}

const currentDirname = dirname(fileURLToPath(import.meta.url))
const projectRoot = resolve(currentDirname, "..")

function parseAgentProfile(value: string): AgentProfile {
    switch (value) {
        case "gemini":
        case "codex":
        case "custom":
            return value
        default:
            throw new InvalidArgumentError("must be one of: gemini, codex, custom")
    }
}

function parsePositiveInteger(value: string): number {
    const parsed = Number.parseInt(value, 10)
    if (!Number.isInteger(parsed) || parsed <= 0) {
        throw new InvalidArgumentError("must be a positive integer")
    }
    return parsed
}

function formatDuration(durationMs: number): string {
    if (durationMs < 1000) {
        return `${durationMs}ms`
    }

    return `${(durationMs / 1000).toFixed(1)}s`
}

function formatToolCall(toolCall: {
    title: string
    kind: string | null | undefined
    status: string | null | undefined
    locations: string[]
}): string {
    const status = toolCall.status ?? "pending"
    const marker = formatToolStatusMarker(status)
    const kind = toolCall.kind ? ` ${toolCall.kind}` : ""
    const locationSummary = formatToolLocations(toolCall.locations)
    const suffix = locationSummary ? `\n   ${locationSummary}` : ""
    return `\n${marker} tool${kind} ${status}: ${toolCall.title}${suffix}\n`
}

function formatToolStatusMarker(status: string): string {
    switch (status) {
        case "completed":
            return "OK"
        case "failed":
            return "!!"
        case "in_progress":
            return ".."
        case "pending":
            return "->"
        default:
            return "--"
    }
}

function formatToolLocations(locations: string[]): string {
    if (locations.length === 0) {
        return ""
    }

    const visibleLocations = locations.slice(0, 3)
    const suffix = locations.length > visibleLocations.length ? ` (+${locations.length - visibleLocations.length} more)` : ""
    return `paths: ${visibleLocations.join(", ")}${suffix}`
}

function resolveAgentCommand(options: ChatOptions): AgentCommand {
    if (options.agentProfile === "custom") {
        if (!options.agentCommand) {
            throw new Error("--agent-command is required when --agent-profile custom is used")
        }
        if (options.codexConfig) {
            throw new Error("--codex-config can only be used with --agent-profile codex")
        }
        return {
            command: options.agentCommand,
            args: options.agentArg ?? [],
        }
    }

    if (options.agentCommand || options.agentArg) {
        throw new Error("--agent-command and --agent-arg can only be used with --agent-profile custom")
    }
    if (options.agentProfile !== "codex" && options.codexConfig) {
        throw new Error("--codex-config can only be used with --agent-profile codex")
    }

    switch (options.agentProfile) {
        case "gemini":
            return {
                command: "gemini",
                args: ["--acp"],
            }
        case "codex":
            return {
                command: resolve(projectRoot, "node_modules/.bin/codex-acp"),
                args: (options.codexConfig ?? []).flatMap((config) => ["-c", config]),
            }
    }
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

function waitForSpawn(childProcess: AgentProcess, command: string): Promise<void> {
    return new Promise((resolve, reject) => {
        childProcess.once("spawn", () => resolve())
        childProcess.once("error", (error) => reject(new Error(`Failed to start ${command}: ${error.message}`)))
    })
}

async function withTimeout<T>(promise: Promise<T>, timeoutMs: number): Promise<T | undefined> {
    let timeout: NodeJS.Timeout | undefined
    const timeoutPromise = new Promise<undefined>((resolve) => {
        timeout = setTimeout(() => resolve(undefined), timeoutMs)
        timeout.unref()
    })

    try {
        return await Promise.race([promise, timeoutPromise])
    } finally {
        if (timeout) {
            clearTimeout(timeout)
        }
    }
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
    const agent = resolveAgentCommand(options)
    const agentProcess = spawn(agent.command, agent.args, {
        cwd,
        stdio: ["pipe", "pipe", "inherit"]
    })
    await waitForSpawn(agentProcess, agent.command)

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
            const start = performance.now()
            const promptResponse: PromptResponse = await connection.prompt(promptParams)
            const durationMs = Math.round(performance.now() - start)
            if (client.consumeDidWriteAgentMessage()) {
                process.stdout.write("\n")
            }
            if (promptResponse.stopReason !== "end_turn") {
                console.log(`[stopped: ${promptResponse.stopReason}]`)
            }
            console.log(`[duration: ${formatDuration(durationMs)}]`)
        }
    } finally {
        rl.close()

        if (init.agentCapabilities?.sessionCapabilities?.close) {
            await withTimeout(
                connection.closeSession({ sessionId: session.sessionId }).catch(() => undefined),
                options.shutdownTimeoutMs
            )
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
    .option("-p, --agent-profile <profile>", "built-in agent profile: gemini, codex, or custom", parseAgentProfile, "gemini")
    .option("--agent-command <command>", "agent command to launch for the custom profile")
    .option("--agent-arg <arg...>", "arguments passed to the custom agent command")
    .option("--codex-config <key=value...>", "configuration overrides passed to codex-acp as -c key=value")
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
