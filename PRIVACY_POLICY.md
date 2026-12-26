# Parley Privacy Policy

*Personal Linux branch, 26 December 2026*

This branch stores meetings on your computer. The transcription and summary settings determine what leaves it. Check the environment of the process that starts Parley, including any desktop service.

## No telemetry

Parley collects **no** usage analytics, crash reports, or tracking data of any kind. It has no analytics SDK and no "phone home" call. Logs are written only to your own disk (`~/.local/state/parley/logs/`).

## What stays on your machine

Parley stores these files locally.

- **Audio recordings**: `~/Documents/parley-recordings/` (or the folder you choose)
- **Transcripts, summaries, speakers, action items and settings**: a SQLite database in `~/.local/share/io.github.hankanman.Parley/`
- **Voice profiles** used for speaker recognition: the same database
- **Downloaded models**: `~/.local/share/io.github.hankanman.Parley/models/`

T3 Code handles local transcription by default. Voice activity detection, speaker diarization and the built-in summary models run on your device. If a reader creates `$XDG_RUNTIME_DIR/parley`, Parley also writes the live transcript there until the recording ends. The reader may process or send this text independently. Local logs can contain transcript text.

## When Parley uses the network

Recording and automatic processing can trigger network requests.

| What | Where it connects | What is sent |
|---|---|---|
| [Live transcription](docs/linux-meetings.md#live-and-final-transcripts) with `PARLEY_LIVE_VOICE` configured | The executable you specify. A Codex Voice helper connects to OpenAI through Codex. | Both microphone and system audio during recording, including silence. This runs independently of live transcript readers. Review the helper before enabling it. Disabling it later cannot recall audio already sent. |
| Downloading a transcription, summary, semantic search, diarization or VAD model | Hugging Face (`huggingface.co`) or GitHub release downloads (`github.com`) | An ordinary file download request. No meeting data. |
| Generating a summary or chapters, answering an "Ask" question, extracting action items (including live action items while recording), drafting a follow-up or preparing a meeting brief **with a remote LLM provider you configured** | The provider you chose: a remote Ollama server, Anthropic, Groq, OpenRouter, OpenAI, or a custom OpenAI-compatible endpoint | The transcript text and prompt needed for that request, plus your API key. That provider's own privacy policy then applies. |
| Listing the models a provider offers, when Settings → Summary shows that provider | The provider you chose (OpenRouter's list needs no key; the others get your API key) | A request for the model list. No meeting data. |
| Calendar sync | The calendar feed URLs you add | A request for the feed. No meeting data. |
| "Check for updates" in the tray menu | GitHub's API (`api.github.com`) | A request for the latest release. No meeting data. |

The built-in summary model and a local Ollama server process summaries locally. Transcription and connected readers have separate settings.

The optional `parley-mcp` server gives an AI client you connect (such as Claude Desktop or Claude Code) access to your meetings. Parley itself sends nothing, but whatever that client reads is then handled under its own privacy policy. Its `semantic_search` tool runs on your computer; only if Ollama is your summary provider does it send the search text to that Ollama server, as Ask Parley does.

## Your control

- **Access and export**: all your data is in ordinary files and a SQLite database you can open, copy or export from the app.
- **Delete**: deleting a meeting in Parley removes its transcript, summary and related data from the database; its audio stays in the recordings folder until you delete it there. To remove everything, delete the folders listed above.
- **Audit**: Parley is open source under the MIT license, so every network call can be checked in the source code.

## Changes to this policy

Changes to this branch are recorded in the [fork](https://github.com/kylan11/Parley/tree/personal).

## Contact

For questions about this build, contact the [fork maintainer](https://github.com/kylan11/Parley). Keep meeting content and credentials out of public reports.
