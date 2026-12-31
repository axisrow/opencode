import { expect, spyOn, test } from "bun:test"
import { Instance } from "../../src/project/instance"
import { Provider } from "../../src/provider/provider"
import { tmpdir } from "../fixture/fixture"

test.each(["silent", "streaming", "disabled"] as const)("provider header timeout: %s", async (mode) => {
  const request = Promise.withResolvers<void>()
  const response = Promise.withResolvers<Response>()
  using server = Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    async fetch(req) {
      await req.text()
      request.resolve()
      if (mode === "silent") return response.promise
      if (mode === "disabled") await Bun.sleep(400)
      return new Response(
        new ReadableStream({
          async start(ctrl) {
            ctrl.enqueue(new TextEncoder().encode(": connected\n\n"))
            await Bun.sleep(400)
            ctrl.enqueue(new TextEncoder().encode("data: [DONE]\n\n"))
            ctrl.close()
          },
        }),
        { headers: { "content-type": "text/event-stream" } },
      )
    },
  })
  await using tmp = await tmpdir({
    init: async (dir) => {
      const options = { baseURL: server.url.href, apiKey: "test", timeout: mode === "disabled" ? false : undefined }
      const local = { npm: "@ai-sdk/openai-compatible", options, models: { "kimi-k3": { name: "Kimi" } } }
      await Bun.write(`${dir}/opencode.json`, JSON.stringify({ provider: { local } }))
    },
  })
  await Instance.provide({
    directory: tmp.path,
    fn: async () => {
      const model = await Provider.getLanguage(await Provider.getModel("local", "kimi-k3"))
      // Only accelerate the five-minute provider deadline.
      const clock = new Proxy(setTimeout, {
        apply(target, self, args) {
          if (args[1] === 300_000) args[1] = 200
          return Reflect.apply(target, self, args)
        },
      })
      using timer = spyOn(globalThis, "setTimeout").mockImplementation(clock)
      try {
        const stream = model.doStream({ prompt: [], abortSignal: AbortSignal.timeout(2000) })
        if (mode === "silent") {
          await expect(stream).rejects.toThrow("Timed out waiting for provider response headers")
        } else {
          const parts: string[] = []
          await (
            await stream
          ).stream.pipeTo(
            new WritableStream({
              write(part) {
                parts.push(part.type)
              },
            }),
          )
          expect(parts.at(-1)).toBe("finish")
        }
        await request.promise
      } finally {
        response.resolve(new Response())
      }
    },
  })
})

test.each(["text/event-stream", "Text/Event-Stream; charset=utf-8"])("provider chunk timeout: %s", async (type) => {
  using server = Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    async fetch(req) {
      await req.text()
      const body = new ReadableStream({
        start(ctrl) {
          ctrl.enqueue(new TextEncoder().encode(": connected\n\n"))
        },
      })
      return new Response(body, { headers: { "content-type": type } })
    },
  })
  const options = { baseURL: server.url.href, apiKey: "test", chunkTimeout: 100 }
  const local = { npm: "@ai-sdk/openai-compatible", options, models: { "kimi-k3": { name: "Kimi" } } }
  await using tmp = await tmpdir({ config: { provider: { local } } })
  await Instance.provide({
    directory: tmp.path,
    fn: async () => {
      const model = await Provider.getLanguage(await Provider.getModel("local", "kimi-k3"))
      const result = await model.doStream({ prompt: [], abortSignal: AbortSignal.timeout(2000) })
      await expect(result.stream.pipeTo(new WritableStream())).rejects.toThrow("SSE read timed out")
    },
  })
})
