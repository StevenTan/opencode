import { expect } from "bun:test"
import { Context, Deferred, Effect, Fiber, Layer, Stream } from "effect"
import { TestClock } from "effect/testing"
import { Node } from "@opencode/util/effect/app-node"
import { LayerNode } from "@opencode/util/effect/layer-node"
import { Credential } from "@opencode/core/credential"
import { Integration } from "@opencode/core/integration"
import { testEffect } from "./lib/effect"
import { ai, AIError, AuthenticationError, HttpContext } from "@opencode/ai/effect"
import { OpenAIChat, OpenAIResponses, OpenResponses } from "@opencode/ai/protocols"
import { Auth, LLMClient, RequestExecutor, type WebSocketChannelExecutor } from "@opencode/ai/route"
import { HttpClient, HttpClientRequest, HttpClientResponse } from "effect/http"
import { ModelAuthRecovery } from "@opencode/core/model-auth-recovery"

const it = testEffect(Layer.empty)

const locations = Effect.gen(function* () {
  const layer = LayerNode.compile(LayerNode.group([Integration.node, Credential.node]), {
    shared: Node.tags.values.global,
  })
  const memo = yield* Layer.makeMemoMap
  const scope = yield* Effect.scope
  const first = yield* Layer.buildWithMemoMap(layer, memo, scope)
  const second = yield* Layer.buildWithMemoMap(layer, memo, scope)
  const a = Context.get(first, Integration.Service)
  const b = Context.get(second, Integration.Service)
  const credentials = Context.get(first, Credential.Service)
  expect(a).not.toBe(b)
  expect(credentials).toBe(Context.get(second, Credential.Service))
  return { a, b, credentials }
})

for (const mode of [
  "refresh",
  "reload",
  "reject",
  "forbidden",
  "compact",
  "websocket",
  "websocket-stream",
  "websocket-forbidden",
  "refresh-denied",
] as const) {
  it.effect(`handles rejected OAuth requests: ${mode}`, () =>
    Effect.gen(function* () {
      const services = yield* locations
      const integrationID = Integration.ID.make("openai")
      const methodID = Integration.MethodID.make("oauth")
      let refreshes = 0
      yield* services.a.transform((editor) =>
        editor.method.update({
          integrationID,
          method: { id: methodID, type: "oauth", label: "OAuth" },
          authorize: () => Effect.die("unused sign-in"),
          refresh: (value) =>
            Effect.gen(function* () {
              refreshes++
              if (mode === "refresh-denied") return yield* Effect.fail(new Error("refresh_token_expired"))
              return Credential.OAuth.make({ ...value, access: "new-access", refresh: "new-refresh" })
            }),
        }),
      )
      const value = Credential.OAuth.make({
        type: "oauth",
        methodID,
        access: "old-access",
        refresh: "old-refresh",
        expires: Number.MAX_SAFE_INTEGER,
      })
      const stored = yield* services.credentials.create({ integrationID, value })
      const connection = { type: "credential" as const, id: stored.id, label: stored.label, method: "oauth" as const }
      const native =
        mode === "compact" || mode.startsWith("websocket")
          ? OpenAIResponses.route.with({ auth: Auth.bearer(value.access) }).model({ id: "fixture" })
          : OpenAIChat.route.with({ auth: Auth.bearer(value.access) }).model({ id: "fixture" })
      const model = ModelAuthRecovery.apply(native, (forceRefresh) =>
        services.a.connection.resolve(connection, { forceRefresh }),
      )
      const seen: Array<string | undefined> = []
      const bodies: string[] = []
      const completed: Array<string | undefined> = []
      const webSocket: WebSocketChannelExecutor = {
        execute: (exchange) =>
          Effect.gen(function* () {
            const token = exchange.connect.headers.authorization
            seen.push(token)
            bodies.push((yield* exchange.driver.create(undefined)).message)
            const error =
              mode === "websocket"
                ? new AIError({
                    reason: new AuthenticationError({
                      message: "Token rejected",
                      ...(mode === "websocket"
                        ? { http: new HttpContext({ url: exchange.connect.url, status: 401, headers: {} }) }
                        : {}),
                    }),
                  })
                : OpenResponses.providerFailure(
                    {
                      type: "error",
                      status: mode === "websocket-forbidden" ? 403 : 401,
                      error: { message: "Token rejected", code: "token_expired" },
                    },
                    "Rejected",
                  )
            if (token !== "Bearer new-access" && mode === "websocket") return yield* error
            return {
              frames:
                token !== "Bearer new-access"
                  ? Stream.fail(error)
                  : Stream.fromIterable(
                      [
                        { type: "response.created", response: { id: "resp_1" } },
                        { type: "response.output_item.added", item: { type: "message", id: "msg_1" } },
                        { type: "response.output_text.delta", item_id: "msg_1", delta: "Recovered" },
                        {
                          type: "response.output_item.done",
                          item: { type: "message", id: "msg_1", content: [{ type: "output_text", text: "Recovered" }] },
                        },
                        { type: "response.completed", response: { id: "resp_1" } },
                      ].map((frame) => JSON.stringify(frame)),
                    ),
              complete: Effect.sync(() => {
                completed.push(token)
              }),
            }
          }),
      }
      const client = Layer.succeed(
        HttpClient.HttpClient,
        HttpClient.make((request) =>
          Effect.gen(function* () {
            seen.push(request.headers.authorization)
            const web = yield* HttpClientRequest.toWeb(request).pipe(Effect.orDie)
            bodies.push(yield* Effect.promise(() => web.text()))
            if (mode === "reload" && seen.length === 1)
              yield* services.credentials.update(stored.id, {
                value: Credential.OAuth.make({ ...value, access: "new-access" }),
              })
            const status =
              mode === "forbidden"
                ? 403
                : mode === "reject" || request.headers.authorization !== "Bearer new-access"
                  ? 401
                  : 200
            const body =
              status !== 200
                ? JSON.stringify({ error: { message: "Token rejected", code: "token_expired" } })
                : mode === "compact"
                  ? JSON.stringify({
                      object: "response.compaction",
                      output: [{ type: "compaction", id: "cmp_1", encrypted_content: "opaque" }],
                      usage: { input_tokens: 10, output_tokens: 1, total_tokens: 11 },
                    })
                  : [
                      {
                        id: "chat_1",
                        choices: [{ delta: { role: "assistant", content: "Recovered" }, finish_reason: null }],
                      },
                      { id: "chat_1", choices: [{ delta: {}, finish_reason: "stop" }] },
                    ]
                      .map((chunk) => `data: ${JSON.stringify(chunk)}\n\n`)
                      .join("") + "data: [DONE]\n\n"
            return HttpClientResponse.fromWeb(
              request,
              new Response(body, {
                status,
                headers: {
                  "content-type": mode === "compact" || status !== 200 ? "application/json" : "text/event-stream",
                },
              }),
            )
          }),
        ),
      )
      const executor = RequestExecutor.layer.pipe(Layer.provide(client))
      const runtime = LLMClient.layer.pipe(Layer.provideMerge(executor))
      const request = ai.request({ model, prompt: "Hello" })
      const result = yield* Effect.gen(function* () {
        if (mode !== "compact")
          return yield* LLMClient.generate(request, mode.startsWith("websocket") ? { webSocket } : undefined)
        const endpoint = model.route.compact?.endpoint
        if (!endpoint) return yield* Effect.die("Compaction endpoint missing")
        return yield* endpoint(request, yield* RequestExecutor.Service)
      }).pipe(Effect.provide(runtime), Effect.result)
      if (mode === "reject" || mode === "forbidden" || mode === "websocket-forbidden" || mode === "refresh-denied") {
        expect(result._tag).toBe("Failure")
        if (result._tag === "Failure" && mode !== "refresh-denied" && mode !== "websocket-forbidden")
          expect(result.failure.status).toBe(mode === "reject" ? 401 : 403)
      } else expect(result._tag).toBe("Success")
      expect(seen).toEqual(
        mode === "forbidden" || mode === "websocket-forbidden"
          ? ["Bearer old-access"]
          : mode === "reload"
            ? ["Bearer old-access", "Bearer new-access"]
            : mode === "refresh-denied"
              ? ["Bearer old-access", "Bearer old-access"]
              : ["Bearer old-access", "Bearer old-access", "Bearer new-access"],
      )
      expect(new Set(bodies).size).toBe(1)
      expect(refreshes).toBe(mode === "reload" || mode === "forbidden" || mode === "websocket-forbidden" ? 0 : 1)
      expect((yield* services.credentials.get(stored.id))?.value).toMatchObject({
        access:
          mode === "forbidden" || mode === "websocket-forbidden" || mode === "refresh-denied"
            ? "old-access"
            : "new-access",
      })
      if (mode.startsWith("websocket"))
        expect(completed).toEqual(mode === "websocket-forbidden" ? [] : ["Bearer new-access"])
    }),
  )
}

for (const cancel of [false, true]) {
  it.effect(`shares refresh across Locations${cancel ? " after the first caller is interrupted" : ""}`, () =>
    Effect.gen(function* () {
      const services = yield* locations
      const entered = yield* Deferred.make<void>()
      const release = yield* Deferred.make<void>()
      const integrationID = Integration.ID.make("openai")
      const methodID = Integration.MethodID.make("oauth")
      let calls = 0
      const registration = {
        integrationID,
        method: { id: methodID, type: "oauth" as const, label: "OAuth" },
        authorize: () => Effect.die("unused sign-in"),
        refresh: (value: Credential.OAuth) =>
          Effect.gen(function* () {
            calls++
            expect(value.refresh).toBe("old-refresh")
            yield* Deferred.succeed(entered, undefined)
            yield* Deferred.await(release)
            return Credential.OAuth.make({
              ...value,
              access: "new-access",
              refresh: "new-refresh",
              expires: Number.MAX_SAFE_INTEGER,
            })
          }),
      }
      yield* services.a.transform((editor) => editor.method.update(registration))
      yield* services.b.transform((editor) => editor.method.update(registration))
      const stored = yield* services.credentials.create({
        integrationID,
        value: Credential.OAuth.make({
          type: "oauth",
          methodID,
          access: "old-access",
          refresh: "old-refresh",
          expires: 1,
        }),
      })
      const connection = { type: "credential" as const, id: stored.id, label: stored.label, method: "oauth" as const }
      const first = yield* services.a.connection.resolve(connection).pipe(Effect.forkScoped)
      yield* Deferred.await(entered)
      if (cancel) yield* Fiber.interrupt(first)
      const second = yield* services.b.connection.resolve(connection).pipe(Effect.forkScoped)
      yield* Effect.yieldNow
      expect(calls).toBe(1)
      yield* Deferred.succeed(release, undefined)
      const value = yield* Fiber.join(second)
      if (!cancel) expect(yield* Fiber.join(first)).toEqual(value)
      expect((yield* services.credentials.get(stored.id))?.value).toEqual(value)
      expect(yield* services.b.connection.resolve(connection)).toEqual(value)
      expect(calls).toBe(1)
    }),
  )
}

it.effect("bounds a stuck integration refresh and allows a later attempt", () =>
  Effect.gen(function* () {
    const services = yield* locations
    const entered = yield* Deferred.make<void>()
    const integrationID = Integration.ID.make("openai")
    const methodID = Integration.MethodID.make("oauth")
    const stored = yield* services.credentials.create({
      integrationID,
      value: Credential.OAuth.make({ type: "oauth", methodID, access: "old", refresh: "refresh", expires: 1 }),
    })
    yield* services.a.transform((editor) =>
      editor.method.update({
        integrationID,
        method: { id: methodID, type: "oauth", label: "OAuth" },
        authorize: () => Effect.die("unused sign-in"),
        refresh: () => Deferred.succeed(entered, undefined).pipe(Effect.andThen(Effect.never)),
      }),
    )
    const connection = { type: "credential" as const, id: stored.id, label: stored.label, method: "oauth" as const }
    const first = yield* services.a.connection.resolve(connection).pipe(Effect.flip, Effect.forkScoped)
    yield* Deferred.await(entered)
    yield* TestClock.adjust("30 seconds")
    expect(yield* Fiber.join(first)).toBeInstanceOf(Integration.AuthorizationError)
    yield* services.a.transform((editor) =>
      editor.method.update({
        integrationID,
        method: { id: methodID, type: "oauth", label: "OAuth" },
        authorize: () => Effect.die("unused sign-in"),
        refresh: (value) =>
          Effect.succeed(Credential.OAuth.make({ ...value, access: "new", expires: Number.MAX_SAFE_INTEGER })),
      }),
    )
    expect(yield* services.a.connection.resolve(connection)).toMatchObject({ access: "new" })
  }),
)
