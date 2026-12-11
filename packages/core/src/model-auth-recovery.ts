export * as ModelAuthRecovery from "./model-auth-recovery.js"

import { AIError, AuthenticationError, LanguageModel } from "@opencode/ai/effect"
import { Auth, type TransportExecution } from "@opencode/ai/route"
import { Effect, Option, Schema, Scope, Stream } from "effect"
import type { Credential } from "./credential.js"
import type { Integration } from "./integration.js"

type Load = (refresh: boolean) => Effect.Effect<Credential.Value | undefined, Integration.AuthorizationError>

const frameStatus = Schema.decodeUnknownOption(
  Schema.fromJsonString(
    Schema.Struct({ status: Schema.optionalKey(Schema.Number), status_code: Schema.optionalKey(Schema.Number) }),
  ),
)

const unauthorized = (error: AIError) => {
  if (error.reason.http) return error.reason.http.status === 401
  if (error.reason._tag !== "Authentication") return false
  const frame = frameStatus(error.reason.body)
  return Option.isNone(frame) || (frame.value.status ?? frame.value.status_code ?? 401) === 401
}

/** Recover rejected ChatGPT authentication before any provider output is consumed. */
export function apply(model: LanguageModel, load: Load): LanguageModel {
  const auth = (refresh: boolean) =>
    Auth.custom((input) =>
      load(refresh).pipe(
        Effect.mapError(
          (error) => new AIError({ reason: new AuthenticationError({ message: error.message, cause: error }) }),
        ),
        Effect.flatMap((value) =>
          Auth.toEffect(Auth.optional(value?.type === "oauth" ? value.access : undefined).bearer())(input),
        ),
      ),
    )
  const recovery = () => {
    let step = 0
    return (error: AIError): Effect.Effect<Auth.Definition, AIError> => {
      if (!unauthorized(error) || step === 2) return Effect.fail(error)
      step++
      return Effect.succeed(auth(step === 2))
    }
  }
  const transport = model.route.transport
  const endpoint = model.route.compact?.endpoint
  return LanguageModel.update(model, {
    route: model.route.with({
      transport: {
        id: transport.id,
        prepare: (input) => transport.prepare(input).pipe(Effect.map((prepared) => ({ input, prepared }))),
        execute: (prepared, request, runtime, options) =>
          Effect.gen(function* () {
            const nextAuth = recovery()
            const retry = (error: AIError): Effect.Effect<TransportExecution<unknown>, AIError, Scope.Scope> =>
              nextAuth(error).pipe(
                Effect.flatMap((auth) =>
                  transport.prepare({ ...prepared.input, auth }).pipe(
                    Effect.flatMap((next) => transport.execute(next, request, runtime, options)),
                    Effect.catch(retry),
                  ),
                ),
              )
            let execution = yield* transport
              .execute(prepared.prepared, request, runtime, options)
              .pipe(Effect.catch(retry))
            let started = false
            const frames = (): Stream.Stream<unknown, AIError> =>
              execution.frames.pipe(
                Stream.tap(() =>
                  Effect.sync(() => {
                    started = true
                  }),
                ),
                Stream.catch((error) => {
                  if (started) return Stream.fail(error)
                  return Stream.unwrap(
                    retry(error).pipe(
                      Effect.map((next) => {
                        execution = next
                        return frames()
                      }),
                    ),
                  )
                }),
              )
            return {
              get http() {
                return execution.http
              },
              get body() {
                return execution.body
              },
              get raw() {
                return execution.raw
              },
              frames: frames(),
              complete:
                execution.complete === undefined ? undefined : Effect.suspend(() => execution.complete ?? Effect.void),
            }
          }),
      },
      ...(endpoint
        ? {
            compact: {
              ...model.route.compact,
              endpoint: (request, executor, options) =>
                Effect.gen(function* () {
                  const nextAuth = recovery()
                  const send = (auth: Auth.Definition): ReturnType<typeof endpoint> =>
                    endpoint(
                      {
                        ...request,
                        model: LanguageModel.update(request.model, { route: request.model.route.with({ auth }) }),
                      },
                      executor,
                      options,
                    ).pipe(Effect.catch((error) => nextAuth(error).pipe(Effect.flatMap(send))))
                  return yield* send(model.route.auth)
                }),
            },
          }
        : {}),
    }),
  })
}
