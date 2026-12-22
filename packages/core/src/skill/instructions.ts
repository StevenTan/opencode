export * as SkillInstructions from "./instructions.js"

import { makeLocationNode } from "@opencode/util/effect/app-node"
import { Context, Effect, Layer, Schema } from "effect"
import { Permission } from "../permission.js"
import { Skill } from "../skill.js"
import { Instructions } from "../instructions/index.js"

const Summary = Schema.Struct({
  id: Skill.ID,
  name: Skill.Name,
  description: Schema.String,
})
type Summary = typeof Summary.Type

const entries = (skills: ReadonlyArray<Summary>) =>
  skills.flatMap((skill) => [
    "  <skill>",
    `    <id>${skill.id}</id>`,
    `    <name>${skill.name}</name>`,
    `    <description>${skill.description}</description>`,
    "  </skill>",
  ])

const render = (skills: ReadonlyArray<Summary>) =>
  [
    "Skills provide specialized instructions and workflows for specific tasks.",
    "Use the skill tool to load a skill when a task matches its description.",
    "The user may also invoke a skill directly. When that happens, its instructions appear in the conversation as a <skill_content> block, the same shape the skill tool returns. A skill that is already present this way does not need to be invoked again.",
    ...(skills.length === 0
      ? ["No skills are currently available."]
      : ["<available_skills>", ...entries(skills), "</available_skills>"]),
  ].join("\n")

const update = Instructions.listUpdate<Summary>({
  key: (skill) => skill.id,
  changed: (before, after) => before.name !== after.name || before.description !== after.description,
  entries,
  render,
  text: {
    replaced: "The available skills have changed. This list supersedes the previous available skills list.",
    added: "New skills are available in addition to those previously listed:",
    changed: "The following skills have changed. Each entry replaces the previously listed skill with the same ID:",
    removed: (ids) => `The following skill IDs are no longer available and must not be used: ${ids}.`,
  },
})

export const openChamberKey = Instructions.Key.make("openchamber/skills")
const Catalog = Schema.Struct({
  text: Schema.String,
  skills: Schema.Array(Schema.Struct({ name: Schema.String, description: Schema.String, path: Schema.String })),
})

// The host owns discovery and grouping. Diff by name so regrouping a directory
// doesn't re-advertise every unchanged skill sharing the same root.
export function openChamber(url: string, token: string, directory: string, rules: Permission.Ruleset) {
  return Instructions.make({
    key: openChamberKey,
    codec: Schema.toCodecJson(Catalog),
    read: Effect.promise(async (signal) => {
      const response = await fetch(new URL("/api/openchamber/skills", url), {
        method: "POST",
        headers: { authorization: "Bearer " + token, "content-type": "application/json" },
        body: JSON.stringify({ directory, rules }),
        signal,
      })
      if (!response.ok) throw new Error(`Skill catalog request failed: ${response.status}`)
      return Schema.decodeUnknownSync(Catalog)(await response.json())
    }),
    render: {
      initial: (catalog) => catalog.text,
      changed: (before, after) => {
        const diff = Instructions.diffByKey(
          before.skills,
          after.skills,
          (skill) => skill.name,
          (a, b) => a.description !== b.description || a.path !== b.path,
        )
        const available = [...diff.added, ...diff.changed.map((item) => item.current)]
        return (
          [
            ...(available.length
              ? [
                  "New or updated skills replace earlier entries by name [name,description,SKILL.md path]:",
                  JSON.stringify(available.map((s) => [s.name, s.description, s.path])),
                ]
              : []),
            ...(diff.removed.length
              ? [`These skills are no longer available: ${JSON.stringify(diff.removed.map((s) => s.name))}`]
              : []),
          ].join("\n") || undefined
        )
      },
    },
  })
}

export interface Interface {
  /** Lists skills the given ruleset does not deny; callers pass the merged agent and Session permissions. */
  readonly load: (permissions: Permission.Ruleset) => Effect.Effect<Instructions.List>
}

export class Service extends Context.Service<Service, Interface>()("@opencode/SkillInstructions") {}

const layer = Layer.effect(
  Service,
  Effect.gen(function* () {
    const skills = yield* Skill.Service

    return Service.of({
      load: Effect.fn("SkillInstructions.load")(function* (permissions) {
        const available = Skill.available(yield* skills.list(), permissions)
          .flatMap((skill) =>
            skill.description === undefined || skill.autoinvoke === false
              ? []
              : [{ id: skill.id, name: skill.name, description: skill.description }],
          )
          .toSorted((a, b) => a.id.localeCompare(b.id))
        return Instructions.make<ReadonlyArray<Summary>>({
          key: Instructions.Key.make("core/skill-guidance"),
          codec: Schema.toCodecJson(Schema.Array(Summary)),
          read: Effect.succeed(available.length === 0 ? Instructions.removed : available),
          render: {
            initial: render,
            changed: update,
            removed: () => "Skill guidance is no longer available. Do not use any previously listed skill.",
          },
        })
      }),
    })
  }),
)

export const node = makeLocationNode({ service: Service, layer, deps: [Skill.node] })
