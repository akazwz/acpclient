import type { Client, RequestPermissionRequest, InitializeRequest, SessionNotification, RequestPermissionResponse, InitializeResponse, NewSessionRequest, NewSessionResponse, PromptRequest, PromptResponse } from '@agentclientprotocol/sdk'
import { ndJsonStream, PROTOCOL_VERSION, ClientSideConnection } from '@agentclientprotocol/sdk'
import { Command, InvalidArgumentError } from 'commander'
import { spawn, type ChildProcessByStdio } from 'node:child_process'
import { dirname, resolve } from 'node:path'
import readline from 'node:readline/promises'
import { Readable, Writable } from 'node:stream'
import { fileURLToPath } from 'node:url'
import { z } from 'zod'

class MyAcpClient implements Client {
    private didWriteAgentMessage = false
    private displayAgentOutput = true
    private messageChunks: string[] = []
    private toolCalls = new Map<string, ToolCallDisplay>()
    private readonly label: string | undefined

    constructor(label?: string) {
        this.label = label
    }

    consumeDidWriteAgentMessage(): boolean {
        const didWriteAgentMessage = this.didWriteAgentMessage
        this.didWriteAgentMessage = false
        return didWriteAgentMessage
    }

    beginPrompt(displayAgentOutput: boolean): void {
        this.displayAgentOutput = displayAgentOutput
        this.didWriteAgentMessage = false
        this.messageChunks = []
    }

    consumeMessageText(): string {
        const text = this.messageChunks.join("")
        this.messageChunks = []
        return text
    }

    async sessionUpdate(params: SessionNotification): Promise<void> {
        const update = params.update
        switch (update.sessionUpdate) {
            case "agent_message_chunk": {
                switch (update.content.type) {
                    case "text": {
                        this.messageChunks.push(update.content.text)
                        if (this.displayAgentOutput) {
                            this.didWriteAgentMessage = true
                            process.stdout.write(update.content.text)
                        }
                        break
                    }
                    default: {
                        this.messageChunks.push(`[${update.content.type}]`)
                        if (this.displayAgentOutput) {
                            this.didWriteAgentMessage = true
                            process.stdout.write(`\n[${update.content.type}]\n`)
                        }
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
                if (this.displayAgentOutput) {
                    process.stdout.write(formatToolCall({
                        title: toolCall.title,
                        kind: toolCall.kind,
                        status: update.status,
                        locations: toolCall.locations,
                    }))
                }
                break
            }
            case "tool_call_update": {
                const toolCall = this.toolCalls.get(update.toolCallId)
                if (this.displayAgentOutput) {
                    process.stdout.write(formatToolCall({
                        title: toolCall?.title ?? update.toolCallId,
                        kind: toolCall?.kind,
                        status: update.status,
                        locations: toolCall?.locations ?? [],
                    }))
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

type MultiOptions = {
    cwd: string
    codexConfig?: string[]
    shutdownTimeoutMs: number
}

type OrchestrateOptions = {
    cwd: string
    codexConfig?: string[]
    shutdownTimeoutMs: number
}

type AgentProfile = "gemini" | "codex" | "custom"

type BuiltInAgentProfile = Exclude<AgentProfile, "custom">

type AgentCommand = {
    command: string
    args: string[]
}

type AgentSession = {
    profile: AgentProfile
    process: AgentProcess
    client: MyAcpClient
    connection: ClientSideConnection
    init: InitializeResponse
    session: NewSessionResponse
}

type RouteTarget = BuiltInAgentProfile | "both"

type PromptAgentOptions = {
    display: boolean
}

type PromptAgentResult = {
    text: string
    stopReason: PromptResponse["stopReason"]
    durationMs: number
}

const orchestrationDecisionSchema = z.discriminatedUnion("action", [
    z.object({
        action: z.literal("direct"),
        prompt: z.string().trim().min(1).optional(),
    }).strict(),
    z.object({
        action: z.literal("delegate"),
        agent: z.literal("gemini"),
        prompt: z.string().trim().min(1),
        followupPrompt: z.string().trim().min(1).optional(),
    }).strict(),
])

type OrchestrationDecision = z.infer<typeof orchestrationDecisionSchema>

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

function formatAgentLabel(profile: AgentProfile): string {
    return profile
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

    killAgentProcess(childProcess, "SIGTERM")

    const timeout = new Promise<void>((resolve) => {
        setTimeout(() => {
            if (childProcess.exitCode === null && childProcess.signalCode === null) {
                killAgentProcess(childProcess, "SIGKILL")
            }
            resolve()
        }, shutdownTimeoutMs).unref()
    })

    await Promise.race([waitForExit(childProcess), timeout])
    childProcess.stdin.destroy()
    childProcess.stdout.destroy()
}

function killAgentProcess(childProcess: AgentProcess, signal: NodeJS.Signals): void {
    if (process.platform === "win32" || childProcess.pid === undefined) {
        childProcess.kill(signal)
        return
    }

    try {
        process.kill(-childProcess.pid, signal)
    } catch {
        childProcess.kill(signal)
    }
}

async function createAgentSession(options: ChatOptions, label?: string): Promise<AgentSession> {
    const cwd = resolve(options.cwd)
    const agent = resolveAgentCommand(options)
    const agentProcess = spawn(agent.command, agent.args, {
        cwd,
        detached: process.platform !== "win32",
        stdio: ["pipe", "pipe", "inherit"]
    })
    await waitForSpawn(agentProcess, agent.command)

    const stream = ndJsonStream(
        Writable.toWeb(agentProcess.stdin),
        Readable.toWeb(agentProcess.stdout) as unknown as ReadableStream<Uint8Array>
    )

    const client = new MyAcpClient(label)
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

    console.log(`${label ? `${label} ` : ""}agent init`, init.agentInfo ? init.agentInfo : null)

    const sessionParams: NewSessionRequest = {
        cwd,
        mcpServers: [],
    }

    const session: NewSessionResponse = await connection.newSession(sessionParams)

    console.log(`${label ? `${label} ` : ""}new session`, session.sessionId)

    return {
        profile: options.agentProfile,
        process: agentProcess,
        client,
        connection,
        init,
        session,
    }
}

async function closeAgentSession(agentSession: AgentSession, shutdownTimeoutMs: number): Promise<void> {
    if (agentSession.init.agentCapabilities?.sessionCapabilities?.close) {
        await withTimeout(
            agentSession.connection.closeSession({ sessionId: agentSession.session.sessionId }).catch(() => undefined),
            shutdownTimeoutMs
        )
    }

    await stopAgent(agentSession.process, shutdownTimeoutMs)
}

async function promptAgent(agentSession: AgentSession, text: string, options: PromptAgentOptions = { display: true }): Promise<PromptAgentResult> {
    const promptParams: PromptRequest = {
        sessionId: agentSession.session.sessionId,
        prompt: [
            {
                type: "text",
                text: text,
            }
        ]
    }
    agentSession.client.beginPrompt(options.display)
    const start = performance.now()
    const promptResponse: PromptResponse = await agentSession.connection.prompt(promptParams)
    const durationMs = Math.round(performance.now() - start)
    const responseText = agentSession.client.consumeMessageText()
    if (options.display && agentSession.client.consumeDidWriteAgentMessage()) {
        process.stdout.write("\n")
    }
    if (options.display && promptResponse.stopReason !== "end_turn") {
        console.log(`[stopped: ${promptResponse.stopReason}]`)
    }
    if (options.display) {
        console.log(`[duration: ${formatDuration(durationMs)}]`)
    }

    return {
        text: responseText,
        stopReason: promptResponse.stopReason,
        durationMs,
    }
}

async function runChat(options: ChatOptions): Promise<void> {
    const agentSession = await createAgentSession(options)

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
            await promptAgent(agentSession, text)
        }
    } finally {
        rl.close()
        await closeAgentSession(agentSession, options.shutdownTimeoutMs)
    }
}

function parseRoute(text: string): { target: RouteTarget, prompt: string } | null {
    const trimmed = text.trim()
    if (!trimmed.startsWith("/")) {
        return null
    }

    const [command, ...rest] = trimmed.slice(1).split(/\s+/)
    const prompt = rest.join(" ").trim()
    switch (command) {
        case "gemini":
        case "codex":
        case "both":
            return { target: command, prompt }
        default:
            return null
    }
}

function buildOrchestrationPrompt(userTask: string): string {
    return `You are the main Codex orchestrator for this CLI.

Decide whether to handle the user's request directly or delegate one frontend/UI/design implementation task to Gemini.

Rules:
- Return JSON only. No markdown, no prose, no code fences.
- Use {"action":"delegate","agent":"gemini","prompt":"...","followupPrompt":"..."} when the task is primarily frontend, UI, visual design, layout, styling, animation, or user-facing screen work.
- Use {"action":"direct","prompt":"..."} for backend, APIs, databases, CLIs, tests, refactors, type errors, build tooling, and general code correctness work.
- The delegate prompt must be self-contained and tell Gemini exactly what to implement or analyze.
- The followupPrompt tells Codex how to continue after Gemini returns.

User task:
${userTask}`
}

function buildOrchestrationRepairPrompt(previousResponse: string): string {
    return `Your previous routing response was not valid JSON for the required schema.

Return only one JSON object matching exactly one of these shapes:
{"action":"direct","prompt":"optional prompt for Codex to execute"}
{"action":"delegate","agent":"gemini","prompt":"frontend/UI task for Gemini","followupPrompt":"optional instruction for Codex after Gemini returns"}

No markdown. No prose. No code fences.

Previous invalid response:
${previousResponse}`
}

function parseOrchestrationDecision(text: string): OrchestrationDecision | null {
    const jsonText = extractJsonObject(text)
    if (!jsonText) {
        return null
    }

    let parsed: unknown
    try {
        parsed = JSON.parse(jsonText)
    } catch {
        return null
    }

    const result = orchestrationDecisionSchema.safeParse(parsed)
    return result.success ? result.data : null
}

function extractJsonObject(text: string): string | null {
    const start = text.indexOf("{")
    const end = text.lastIndexOf("}")
    if (start === -1 || end === -1 || end <= start) {
        return null
    }

    return text.slice(start, end + 1)
}

async function getOrchestrationDecision(mainSession: AgentSession, userTask: string): Promise<OrchestrationDecision | null> {
    const planning = await promptAgent(mainSession, buildOrchestrationPrompt(userTask), { display: false })
    const decision = parseOrchestrationDecision(planning.text)
    if (decision) {
        return decision
    }

    const repaired = await promptAgent(mainSession, buildOrchestrationRepairPrompt(planning.text), { display: false })
    return parseOrchestrationDecision(repaired.text)
}

async function runMulti(options: MultiOptions): Promise<void> {
    const cwd = resolve(options.cwd)
    const sessions = new Map<BuiltInAgentProfile, AgentSession>()

    try {
        for (const profile of ["gemini", "codex"] satisfies BuiltInAgentProfile[]) {
            const sessionOptions: ChatOptions = {
                agentProfile: profile,
                cwd,
                shutdownTimeoutMs: options.shutdownTimeoutMs,
            }
            if (profile === "codex" && options.codexConfig) {
                sessionOptions.codexConfig = options.codexConfig
            }
            sessions.set(profile, await createAgentSession(sessionOptions, `[${formatAgentLabel(profile)}]`))
        }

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

                const route = parseRoute(text)
                if (!route || !route.prompt) {
                    console.log("Use /gemini <prompt>, /codex <prompt>, /both <prompt>, or /exit")
                    continue
                }

                const targets = route.target === "both" ? ["gemini", "codex"] satisfies BuiltInAgentProfile[] : [route.target]
                for (const target of targets) {
                    const session = sessions.get(target)
                    if (!session) {
                        console.log(`[${target}] unavailable`)
                        continue
                    }
                    console.log(`[${target}]`)
                    await promptAgent(session, route.prompt)
                }
            }
        } finally {
            rl.close()
        }
    } finally {
        await Promise.allSettled([...sessions.values()].map((session) => closeAgentSession(session, options.shutdownTimeoutMs)))
    }
}

async function runOrchestrate(options: OrchestrateOptions): Promise<void> {
    const cwd = resolve(options.cwd)
    const mainSessionOptions: ChatOptions = {
        agentProfile: "codex",
        cwd,
        shutdownTimeoutMs: options.shutdownTimeoutMs,
    }
    if (options.codexConfig) {
        mainSessionOptions.codexConfig = options.codexConfig
    }

    const mainSession = await createAgentSession(mainSessionOptions, "[main:codex]")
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

            const decision = await getOrchestrationDecision(mainSession, text)

            if (!decision || decision.action === "direct") {
                if (!decision) {
                    console.log("[main:codex] routing fallback: direct")
                } else {
                    console.log("[main:codex] route: direct")
                }
                await promptAgent(mainSession, decision?.prompt ?? text)
                continue
            }

            console.log("[main:codex] route: delegate -> gemini")
            const geminiSession = await createAgentSession({
                agentProfile: "gemini",
                cwd,
                shutdownTimeoutMs: options.shutdownTimeoutMs,
            }, "[sub:gemini]")

            let geminiResult: PromptAgentResult
            try {
                geminiResult = await promptAgent(geminiSession, decision.prompt)
            } finally {
                await closeAgentSession(geminiSession, options.shutdownTimeoutMs)
            }

            const followupPrompt = decision.followupPrompt ?? "Review the Gemini subagent result, integrate the relevant outcome, and continue or summarize the work."
            await promptAgent(mainSession, `${followupPrompt}

Original user task:
${text}

Gemini subagent result:
${geminiResult.text}`)
        }
    } finally {
        rl.close()
        await closeAgentSession(mainSession, options.shutdownTimeoutMs)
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

program
    .command("multi")
    .description("Start Gemini and Codex ACP sessions and route prompts with slash commands")
    .option("--codex-config <key=value...>", "configuration overrides passed to codex-acp as -c key=value")
    .option("-C, --cwd <path>", "working directory for the agent sessions", process.cwd())
    .option("--shutdown-timeout-ms <ms>", "milliseconds to wait before force killing an agent", parsePositiveInteger, 1000)
    .action(async (options: MultiOptions) => {
        try {
            await runMulti(options)
        } catch (error) {
            if (error instanceof Error) {
                console.error(error.message)
            } else {
                console.error(error)
            }
            process.exitCode = 1
        }
    })

program
    .command("orchestrate")
    .description("Start Codex as the main agent and spawn Gemini subagents on demand")
    .option("--codex-config <key=value...>", "configuration overrides passed to the main codex-acp as -c key=value")
    .option("-C, --cwd <path>", "working directory for the agent sessions", process.cwd())
    .option("--shutdown-timeout-ms <ms>", "milliseconds to wait before force killing an agent", parsePositiveInteger, 1000)
    .action(async (options: OrchestrateOptions) => {
        try {
            await runOrchestrate(options)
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
