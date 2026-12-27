# Codex dictation on Linux

The microphone in the agent composer records up to three minutes and appends
recognized text to the current draft. It works with any selected agent and
never submits the message. Audio is sent to OpenAI; processing takes at least
as long as the recording.

Zed uses the Codex CLI configured by `agent_servers.codex-acp.env.CODEX_PATH`,
then the `CODEX_PATH` environment variable, then the Codex bundled with the
Zed ACP registry agent, or finally `codex` on `PATH`. The microphone is disabled
when no executable is found. The gateway currently accepts only Codex CLI
0.180.0, whose realtime protocol and isolation behavior were tested. Unsupported
versions report an error when recording is processed.

The gateway runs the stock Codex `app-server` with a temporary Codex home. It
links the existing `auth.json` into that home, so sign in to Codex with ChatGPT
using the file-based credential store first. The temporary home excludes the
user's Codex configuration, MCP servers and plugins. API keys are not passed
to the child process. The server's realtime sideband is directed to an inert
loopback WebSocket, so it cannot receive voice events or delegate them into an
agent turn; transcripts are read directly from the WebRTC data channel. The
loopback connection is checked before audio is played. An unexpected agent turn
also stops the session. The original login may be updated by Codex when it
refreshes credentials. If the login, network or voice session fails,
the existing draft is kept.

This experimental integration needs Node.js 22+, Codex CLI 0.180.0, and the
native Node WebRTC library. Linux bundles include this library. For a source
build, install it on the machine running Zed with
`./script/install-codex-dictation-webrtc`. It is installed under
`${XDG_DATA_HOME:-~/.local/share}/zed/codex-dictation`. The audio transport does
not require a browser. Each recording currently uses its own voice session.

Run the client checks with `python3 script/test-codex-dictation.py`.
