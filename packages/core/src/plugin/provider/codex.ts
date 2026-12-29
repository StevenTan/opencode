import type { LLMRequest } from "@opencode/ai/effect"
import { isRecord } from "@opencode/util/record"

export const codexBaseURL = "https://chatgpt.com/backend-api/codex"

/** Apply after the ChatGPT provider has selected the final endpoint and set its originator. */
export function composerPrediction(
  request: LLMRequest,
  source: { trigger: string; sessionID: string; turnID?: string },
): LLMRequest | undefined {
  const { model, headers, http } = request
  if (
    model.provider !== "openai" ||
    model.route.id !== "openai-responses" ||
    model.route.endpoint.baseURL?.replace(/\/+$/, "") !== codexBaseURL ||
    headers?.originator !== "opencode"
  )
    return
  const client = http?.body?.client_metadata
  const turnMetadata = JSON.stringify({
    thread_source: "composer_predictions",
    turn_trigger: "composer_predictions",
    prediction_source_thread_id: source.sessionID,
    prediction_source_turn_id: source.turnID,
    prediction_trigger: source.trigger,
  })
  return {
    ...request,
    headers: { ...headers, "x-codex-turn-metadata": turnMetadata },
    http: {
      ...http,
      body: {
        ...http?.body,
        client_metadata: { ...(isRecord(client) ? client : {}), "x-codex-turn-metadata": turnMetadata },
      },
    },
  }
}
