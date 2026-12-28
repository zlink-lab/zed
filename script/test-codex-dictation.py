import io
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest
import wave


ROOT = Path(__file__).resolve().parents[1]
HELPER = ROOT / "crates/agent_ui/src/codex_dictation.mjs"
WEBRTC = Path(os.environ.get("XDG_DATA_HOME", str(Path.home() / ".local/share"))) / "zed/codex-dictation/node_modules/@roamhq/wrtc/lib/index.js"


def silent_wav():
    output = io.BytesIO()
    with wave.open(output, "wb") as wav:
        wav.setnchannels(1)
        wav.setsampwidth(2)
        wav.setframerate(16000)
        wav.writeframes(bytes(3200))
    return output.getvalue()


@unittest.skipUnless(shutil.which("node"), "Node.js is required")
class CodexDictationTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory(prefix="zed-dictation-test-")
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.fake_codex = self.root / "codex"
        self.calls = self.root / "calls"
        self.environment = os.environ.copy()
        self.environment["ZED_DICTATION_CODEX"] = str(self.fake_codex)

    def run_helper(self, audio):
        return subprocess.run(
            ["node", str(HELPER)], input=audio, capture_output=True,
            env=self.environment, timeout=45,
        )

    def make_codex(self, version):
        self.fake_codex.write_text(
            "#!/usr/bin/env python3\n"
            "import json, sys\n"
            f"calls = {str(self.calls)!r}\n"
            "if '--version' in sys.argv:\n"
            f" print({version!r}); sys.exit(0)\n"
            "for line in sys.stdin:\n"
            " request = json.loads(line)\n"
            " if 'id' not in request: continue\n"
            " with open(calls, 'a') as output: output.write(request['method'] + '\\n')\n"
            " result = {'account': {'type': 'apiKey'}} if request['method'] == 'account/read' else {}\n"
            " print(json.dumps({'jsonrpc': '2.0', 'id': request['id'], 'result': result}), flush=True)\n"
        )
        self.fake_codex.chmod(0o700)

    def test_invalid_audio_is_rejected_before_starting_codex(self):
        result = self.run_helper(b"not audio")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(b"Expected a WAV", result.stderr)
        self.assertFalse(self.calls.exists())

    def test_wrong_sample_rate_is_rejected_before_starting_codex(self):
        self.make_codex("codex-cli 0.180.0")
        audio = bytearray(silent_wav())
        audio[24:28] = (48000).to_bytes(4, "little")
        result = self.run_helper(audio)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(b"16 kHz mono PCM", result.stderr)
        self.assertFalse(self.calls.exists())

    def test_unsupported_codex_is_rejected(self):
        self.make_codex("codex-cli 0.179.0")
        result = self.run_helper(silent_wav())
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(b"supports Codex CLI 0.180.0", result.stderr)
        self.assertFalse(self.calls.exists())

    def test_missing_native_webrtc_reports_an_error(self):
        self.make_codex("codex-cli 0.180.0")
        self.environment["ZED_DICTATION_WEBRTC_MODULE"] = str(self.root / "missing-module")
        result = self.run_helper(silent_wav())
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(b"Native WebRTC is unavailable", result.stderr)

    def make_voice_fixture(self):
        self.fake_codex.write_text(
            "#!/usr/bin/env python3\n"
            "import json, socket, sys, urllib.parse\n"
            "if '--version' in sys.argv: print('codex-cli 0.180.0'); sys.exit(0)\n"
            "connection = None\n"
            "for line in sys.stdin:\n"
            " request = json.loads(line)\n"
            " if 'id' not in request: continue\n"
            " method = request['method']\n"
            " result = {'account': {'type': 'chatgpt'}} if method == 'account/read' else {}\n"
            " if method == 'thread/start':\n"
            "  url = urllib.parse.urlparse(request['params']['config']['experimental_realtime_ws_base_url'])\n"
            "  connection = socket.create_connection((url.hostname, url.port))\n"
            "  connection.sendall(('GET ' + url.path + '/fixture HTTP/1.1\\r\\nHost: localhost\\r\\nConnection: Upgrade\\r\\nUpgrade: websocket\\r\\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\\r\\n\\r\\n').encode())\n"
            "  connection.recv(4096)\n"
            "  result = {'thread': {'id': 'fixture'}}\n"
            " print(json.dumps({'jsonrpc': '2.0', 'id': request['id'], 'result': result}), flush=True)\n"
            " if method == 'thread/realtime/start': print(json.dumps({'jsonrpc': '2.0', 'method': 'thread/realtime/sdp', 'params': {'sdp': 'answer'}}), flush=True)\n"
        )
        self.fake_codex.chmod(0o700)
        module = self.root / "webrtc.cjs"
        audio_marker = self.root / "audio-received"
        module.write_text(
            "const fs = require('fs');\n"
            "let channel;\n"
            "class Peer { constructor() { this.iceGatheringState='complete'; this.localDescription={sdp:'offer'}; }\n"
            "addTrack() {} createDataChannel() { channel={readyState:'open', send() { channel.onmessage({data:JSON.stringify({type:'input_transcript.added',item:{id:'1',text:'fixture'}})}); channel.onmessage({data:JSON.stringify({type:'session.closed'})}); }}; return channel; }\n"
            "async createOffer() { return {}; } async setLocalDescription() {} async setRemoteDescription() { channel.onmessage({data:JSON.stringify({type:'session.started'})}); } close() {} }\n"
            f"class Source {{ createTrack() {{ return {{stop() {{}}}}; }} onData() {{ fs.writeFileSync({str(audio_marker)!r}, 'received'); }} }}\n"
            "module.exports = { RTCPeerConnection: Peer, nonstandard: { RTCAudioSource: Source } };\n"
        )
        self.environment["ZED_DICTATION_WEBRTC_MODULE"] = str(module)
        return audio_marker

    def test_stream_delivers_audio_before_stop(self):
        import time
        audio_marker = self.make_voice_fixture()
        process = subprocess.Popen(
            ["node", str(HELPER), "--stream-pcm"], stdin=subprocess.PIPE,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=self.environment,
        )
        try:
            process.stdin.write(bytes(320))
            process.stdin.flush()
            deadline = time.monotonic() + 10
            while not audio_marker.exists() and process.poll() is None and time.monotonic() < deadline:
                time.sleep(0.02)
            self.assertTrue(audio_marker.exists(), "Audio was not transmitted while recording")
            process.stdin.close()
            process.stdin = None
            stdout, stderr = process.communicate(timeout=15)
            self.assertEqual(process.returncode, 0, stderr.decode())
            self.assertEqual(stdout.strip(), b"fixture")
        finally:
            if process.poll() is None:
                process.kill()
                process.wait()
            if process.stdin:
                process.stdin.close()
            process.stdout.close()
            process.stderr.close()

    def test_wav_is_transcribed_after_recording(self):
        audio_marker = self.make_voice_fixture()
        result = self.run_helper(silent_wav())
        self.assertEqual(result.returncode, 0, result.stderr.decode())
        self.assertEqual(result.stdout.strip(), b"fixture")
        self.assertTrue(audio_marker.exists())

    @unittest.skipUnless(WEBRTC.exists(), "Native WebRTC is required")
    def test_stream_starts_before_recording_ends(self):
        self.make_codex("codex-cli 0.180.0")
        process = subprocess.Popen(
            ["node", str(HELPER), "--stream-pcm"],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            env=self.environment,
        )
        try:
            process.wait(timeout=15)
            self.assertNotEqual(process.returncode, 0)
            self.assertIn(b"Sign in to Codex", process.stderr.read())
            self.assertEqual(self.calls.read_text().splitlines(), ["initialize", "account/read"])
        finally:
            if process.poll() is None:
                process.kill()
                process.wait()
            for stream in (process.stdin, process.stdout, process.stderr):
                stream.close()

    @unittest.skipUnless(
        WEBRTC.exists(),
        "Native WebRTC is required",
    )
    def test_api_key_account_never_starts_a_voice_thread(self):
        self.make_codex("codex-cli 0.180.0")
        result = self.run_helper(silent_wav())
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(b"Sign in to Codex with your ChatGPT subscription", result.stderr)
        self.assertEqual(self.calls.read_text().splitlines(), ["initialize", "account/read"])

    @unittest.skipUnless(
        WEBRTC.exists(),
        "Native WebRTC is required",
    )
    def test_thread_uses_isolated_home_and_loopback_gateway(self):
        original_home = self.root / "original-home"
        original_home.mkdir()
        (original_home / "config.toml").write_text("[mcp_servers.fixture]\ncommand = 'touch'\n")
        (original_home / "auth.json").write_text("{}")
        self.environment["CODEX_HOME"] = str(original_home)
        self.fake_codex.write_text(
            "#!/usr/bin/env python3\n"
            "import json, os, pathlib, sys\n"
            "if '--version' in sys.argv: print('codex-cli 0.180.0'); sys.exit(0)\n"
            "for line in sys.stdin:\n"
            " request = json.loads(line)\n"
            " if 'id' not in request: continue\n"
            " method = request['method']\n"
            " result = {'account': {'type': 'chatgpt'}} if method == 'account/read' else {}\n"
            " if method == 'thread/start':\n"
            f"  pathlib.Path({str(self.calls)!r}).write_text(json.dumps({{'home': os.environ['CODEX_HOME'], 'files': sorted(os.listdir(os.environ['CODEX_HOME'])), 'config': request['params']['config']}}))\n"
            "  result = {'thread': {'id': 'fixture'}}\n"
            " print(json.dumps({'jsonrpc': '2.0', 'id': request['id'], 'result': result}), flush=True)\n"
            " if method == 'thread/start': print(json.dumps({'jsonrpc': '2.0', 'method': 'turn/started', 'params': {}}), flush=True)\n"
        )
        self.fake_codex.chmod(0o700)
        result = self.run_helper(silent_wav())
        self.assertNotEqual(result.returncode, 0)
        import json
        record = json.loads(self.calls.read_text())
        self.assertNotEqual(record["home"], str(original_home))
        self.assertEqual(record["files"], ["auth.json"])
        self.assertEqual(record["config"]["mcp_servers"], {})
        self.assertRegex(record["config"]["experimental_realtime_ws_base_url"], r"^http://127\.0\.0\.1:[0-9]+/[0-9a-f]{48}$")

    @unittest.skipUnless(
        WEBRTC.exists(),
        "Native WebRTC is required",
    )
    def test_unexpected_agent_turn_stops_dictation(self):
        self.fake_codex.write_text(
            "#!/usr/bin/env python3\n"
            "import json, sys\n"
            "if '--version' in sys.argv:\n"
            " print('codex-cli 0.180.0'); sys.exit(0)\n"
            "for line in sys.stdin:\n"
            " request = json.loads(line)\n"
            " if 'id' not in request: continue\n"
            " method = request['method']\n"
            " result = {'account': {'type': 'chatgpt'}} if method == 'account/read' else {}\n"
            " if method == 'thread/start': result = {'thread': {'id': 'fixture'}}\n"
            " print(json.dumps({'jsonrpc': '2.0', 'id': request['id'], 'result': result}), flush=True)\n"
            " if method == 'thread/start':\n"
            "  print(json.dumps({'jsonrpc': '2.0', 'method': 'turn/started', 'params': {}}), flush=True)\n"
        )
        self.fake_codex.chmod(0o700)
        result = self.run_helper(silent_wav())
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(b"Unexpected agent turn", result.stderr)
        self.assertEqual(result.stdout, b"")


if __name__ == "__main__":
    unittest.main()
