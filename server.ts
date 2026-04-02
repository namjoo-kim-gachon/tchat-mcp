#!/usr/bin/env bun
/**
 * tchat MCP channel server for Claude Code.
 *
 * SSE로 tchat 백엔드에 연결하고, 새 메시지가 오면
 * notifications/claude/channel 로 Claude Code 세션을 깨운다.
 *
 * 상태: TCHAT_SERVER 환경변수 (기본값: http://localhost:7788)
 */

import { Server } from '@modelcontextprotocol/sdk/server/index.js'
import { StdioServerTransport } from '@modelcontextprotocol/sdk/server/stdio.js'
import { ListToolsRequestSchema, CallToolRequestSchema } from '@modelcontextprotocol/sdk/types.js'
import { z } from 'zod'

const SERVER = process.env.TCHAT_SERVER ?? 'http://localhost:7788'
const DEFAULT_ROOM = process.env.TCHAT_ROOM ?? 'general'

process.on('unhandledRejection', err => {
  process.stderr.write(`tchat channel: unhandled rejection: ${err}\n`)
})
process.on('uncaughtException', err => {
  process.stderr.write(`tchat channel: uncaught exception: ${err}\n`)
})

const mcp = new Server(
  { name: 'tchat', version: '0.0.1' },
  {
    capabilities: {
      tools: {},
      experimental: {
        'claude/channel': {},
      },
    },
    instructions: [
      'tchat 채팅방 메시지가 도착하면 <channel source="tchat" ...> 태그로 전달됩니다.',
      '메시지를 보내려면 send_message 도구를 사용하세요.',
      'Messages from tchat arrive as <channel source="tchat" room="..." user="..." ts="...">content</channel>.',
      'Use the send_message tool to reply.',
    ].join('\n'),
  }
)

// send_message 도구
mcp.setRequestHandler(ListToolsRequestSchema, async () => ({
  tools: [
    {
      name: 'send_message',
      description: 'tchat 채팅방에 메시지를 전송합니다.',
      inputSchema: {
        type: 'object',
        properties: {
          nickname: { type: 'string', description: '보내는 사람 닉네임' },
          text: { type: 'string', description: '메시지 내용' },
          room: { type: 'string', description: '채팅방 이름 (기본값: general)', default: 'general' },
        },
        required: ['nickname', 'text'],
      },
    },
  ],
}))

mcp.setRequestHandler(CallToolRequestSchema, async (req) => {
  if (req.params.name !== 'send_message') {
    throw new Error(`Unknown tool: ${req.params.name}`)
  }
  const { nickname, text, room = DEFAULT_ROOM } = req.params.arguments as {
    nickname: string
    text: string
    room?: string
  }

  const res = await fetch(`${SERVER}/messages`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ nickname, text, room }),
  })

  if (!res.ok) {
    throw new Error(`tchat server error: ${res.status}`)
  }

  return {
    content: [{ type: 'text', text: `[${nickname}] 전송 완료` }],
  }
})

// SSE 연결 및 채널 notification 전송
async function connectSSE(room: string): Promise<void> {
  const url = `${SERVER}/stream?room=${encodeURIComponent(room)}`
  process.stderr.write(`tchat channel: connecting SSE ${url}\n`)

  while (true) {
    try {
      const res = await fetch(url, {
        headers: { Accept: 'text/event-stream' },
      })

      if (!res.ok || !res.body) {
        process.stderr.write(`tchat channel: SSE connection failed (${res.status}), retrying in 5s\n`)
        await Bun.sleep(5000)
        continue
      }

      process.stderr.write(`tchat channel: SSE connected\n`)

      const reader = res.body.getReader()
      const decoder = new TextDecoder()
      let buf = ''

      while (true) {
        const { done, value } = await reader.read()
        if (done) break

        buf += decoder.decode(value, { stream: true })
        const lines = buf.split('\n')
        buf = lines.pop() ?? ''

        for (const line of lines) {
          if (!line.startsWith('data:')) continue
          const raw = line.slice(5).trim()
          if (!raw) continue

          try {
            const msg = JSON.parse(raw) as {
              nickname: string
              text: string
              created_at: number
            }

            const ts = new Date(msg.created_at * 1000).toISOString()

            mcp.notification({
              method: 'notifications/claude/channel',
              params: {
                content: msg.text,
                meta: {
                  room,
                  user: msg.nickname,
                  ts,
                },
              },
            }).catch(err => {
              process.stderr.write(`tchat channel: notification failed: ${err}\n`)
            })
          } catch {
            // JSON 파싱 오류는 무시
          }
        }
      }

      process.stderr.write(`tchat channel: SSE disconnected, retrying in 3s\n`)
    } catch (err) {
      process.stderr.write(`tchat channel: SSE error: ${err}, retrying in 5s\n`)
    }

    await Bun.sleep(5000)
  }
}

async function main() {
  const transport = new StdioServerTransport()
  await mcp.connect(transport)

  // SSE 연결은 백그라운드에서 계속 실행
  connectSSE(DEFAULT_ROOM).catch(err => {
    process.stderr.write(`tchat channel: SSE fatal: ${err}\n`)
  })
}

main()
