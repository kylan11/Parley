# Linux meeting recorder

The [personal branch](https://github.com/kylan11/Parley/tree/personal) builds on [Parley v0.6.1](https://github.com/Hankanman/Parley/tree/v0.6.1). Transcription uses the local T3 Code app by default. Recording works independently of the summary provider and any downstream review service. For the standard speech engine, use [upstream Parley](https://github.com/Hankanman/Parley/releases).

## Install from a release

Use the [Linux archive](https://github.com/kylan11/Parley/releases/tag/v0.6.1-12) on x86-64. The desktop needs PipeWire, a working tray, notification actions, Vulkan, FUSE 3 and the usual X11 libraries. The helper uses system Python and FFmpeg. On a machine with managed packages, upgrade the recorder and helper together through the package manager. For a manual install, run these commands in an empty directory.

```sh
set -eu
tag=v0.6.1-12
base=https://github.com/kylan11/Parley/releases/download/$tag
file=parley-meetings-${tag#v}-x86_64.tar.gz
curl -fLO "$base/$file"
curl -fLO "$base/$file.sha256"
sha256sum --check "$file.sha256"
tar -xzf "$file"
sudo install -Dm755 t3-transcribe /usr/bin/t3-transcribe
install -Dm755 Parley-0.6.1-x86_64.AppImage "$HOME/.local/bin/parley-meetings"
```

For local transcription, open T3 Code, select a local voice model that supports Italian and English and try dictation. Run `t3-transcribe --check` as the desktop user. It prints the selected model when the worker is ready. Keep T3 running during local calls. The helper also accepts a WAV file with `-f` or 16 kHz mono signed PCM16 on standard input with `--pcm`. The latter accepts `--preview` and both accept `-l auto`, `-l it` or `-l en`. Other clients can use the helper with the recorder closed.

The [speech helper](../scripts/t3-transcribe) asks the local T3 CLI for a ten-minute session with `orchestration:operate` access. This scope grants more than transcription. The helper caches the credential in your private runtime directory and sends audio to the local T3 process. Summary providers can receive transcript text. Check the provider settings before enabling automatic summaries.

Run `parley-meetings` and choose a microphone and system output. To use local calendars, install Caldir at `~/.local/bin/caldir`, keep its store synchronized and subscribe to the intended calendars with `caldir://<slug>`. Camera or microphone access alone does not identify a browser tab.

## Live and final transcripts

The standalone package uses T3 Code locally. An installation with a separate Codex Voice helper can set `PARLEY_LIVE_VOICE` to its absolute executable path before starting Parley. **The helper receives microphone and system audio throughout recording and sends it to OpenAI through Codex**, even with the recording view closed and no assistant running. Use it only when permitted. Check the service environment as well as your shell. Restart without this variable to return to local speech.

With Voice configured, Parley saves the live captions, refines speaker labels and summarizes the saved transcript. Silence and gaps in captions never trigger local transcription. If Voice cannot start or disconnects, Parley warns you and keeps the captions it received. By default, recording continues without new captions.

To switch to T3 Code on a Voice failure, enable **Settings → Recording → Local transcription fallback** before recording and keep T3 Code running. The switch is off by default. Imports and **Retranscribe audio** always use T3 Code. Turn on **Keep call audio** before the call if you want to retry later.

The helper is separate from the archive. Parley passes the language as the first argument and writes newline-delimited JSON to stdin. Each line contains a `source` (`mic` or `system`) and `audio` (base64 mono 16 kHz signed 16-bit little-endian PCM). On stdout the helper prefixes each JSON line with `PARLEY ` and sends `source`, `event` (`ready`, `delta`, `done` or `error`) and `text`. Deltas append to the current text. Parley sends `{"stop":true}` at the end. The helper must also close both sessions on EOF.

A local reader can create `$XDG_RUNTIME_DIR/parley` with mode `0700` to receive text. Parley appends timestamped recording events, provisional text and final segments to `live.ndjson` in that directory. It removes the file at the end of the recording or on the next launch after a crash. Check where the reader sends the text before enabling it.

With local transcription, Parley transcribes the audio again after the call before the summary runs. With **Keep call audio** off, the recording exists only for this pass. Parley deletes it once the final transcript is saved. If the pass fails, the live transcript stays and so does the audio. Retry with **Retranscribe audio** within 7 days, after which Parley deletes the temporary audio. The marker is `temporary_audio` in the meeting's `metadata.json`. Imports and recordings made with the setting on are retained.

## Read the extraction result

Read the meeting, summary and extracted action items in the same SQLite transaction. A completed summary is visible in the UI while extraction runs. Look for this object in the JSON stored in `summary_processes.result`.

```json
{"action_extraction":{"version":1,"pass":"92eda983-d46c-4634-9da2-13c424d783cb","status":"completed"}}
```

Each automatic pass or manual retry starts as `pending` with a fresh lowercase UUIDv4. A successful pass replaces the meeting's `source = 'summary'` rows in `action_items` and marks the result `completed` in the same transaction. An empty list is valid. An older pass cannot replace a newer pass's rows.

A failed request, unreadable response or failed write leaves the previous items in place. The pass becomes `failed` if SQLite can persist the failure. A crash may leave it pending. The manual markdown fallback for a meeting without transcript segments can populate the UI but leaves transcript extraction failed.

Only use results from a completed meeting and completed summary with a successful version 1 pass. Hold missing, unknown or failed results for review. Check partial summaries, edits and the expected template separately. If a review takes time, verify the pass and rows again before acting.

## Build and update

Keep `main` aligned with [upstream](https://github.com/Hankanman/Parley). Build releases from `personal` and start individual upstream fixes from `main`. When a release includes the [PipeWire node property fix](https://github.com/Hankanman/Parley/pull/170), check both watcher callbacks before dropping the local change. Retest notification language selection, call detection after startup, both audio channels, Caldir titles, vocabulary corrections and automatic summaries with the window open and closed to the tray.

Follow the [Linux build instructions](building_in_linux.md). Use a clean checkout and an isolated profile. For distributed builds use neutral paths for both the source and Cargo cache. Rust can embed either path in the binaries.

```sh
set -eu
export PARLEY_APPIMAGE_TOOLS_DIR="$PWD/target/tools"
mkdir -p "$PARLEY_APPIMAGE_TOOLS_DIR"
tool="$PARLEY_APPIMAGE_TOOLS_DIR/linuxdeploy-x86_64.AppImage"
curl -fL https://github.com/linuxdeploy/linuxdeploy/releases/download/1-alpha-20251107-1/linuxdeploy-x86_64.AppImage -o "$tool"
echo "c20cd71e3a4e3b80c3483cef793cda3f4e990aca14014d23c544ca3ce1270b4d  $tool" | sha256sum --check -
chmod +x "$tool"
cargo fetch --locked --target x86_64-unknown-linux-gnu
export CARGO_NET_OFFLINE=true
cargo test --locked -p parley-core --lib --features vulkan
./build.sh vulkan
```

SPIRV-Tools 1.4.370 rejects a shader in the bundled whisper.cpp and llama.cpp, and the build then stops at link time with undefined `set_rows_*_rte` symbols. Until both crates drop the duplicate `rte.glsl` include, put a `glslc` built with SPIRV-Tools 1.4.363 first on `PATH`, for example shaderc 2026.4 from the Arch Linux Archive.

For distribution, collect notices for the bundled dependencies in `THIRD-PARTY-NOTICES.txt`. Inspect the extracted AppImage and Git author, committer and tagger details before publishing.

```sh
set -eu
version=$(./scripts/version.sh)
file="parley-meetings-$version-11-x86_64.tar.gz"
tar --owner=0 --group=0 --numeric-owner --mtime="@$(git log -1 --format=%ct)" \
  -czf "$file" "Parley-$version-x86_64.AppImage" LICENSE.md THIRD-PARTY-NOTICES.txt \
  -C scripts t3-transcribe -C ../parley-gpui/packaging/linux parley.desktop icon.png
sha256sum "$file" > "$file.sha256"
```

Attach the archive and checksum to the corresponding GitHub release. When updating, change the release number in the tag and archive together. Keep the upstream version in the AppImage filename.
