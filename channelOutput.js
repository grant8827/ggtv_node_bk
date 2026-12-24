import { spawn } from "node:child_process";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

// The channel feed: one stream that always carries what is on air, for cable companies and
// other partners who need a single URL. It relays the live show while the studio is live, the
// server's playlist playout otherwise, and a black slate when nothing is on, so the URL never
// goes dark. The GGTV logo is on everything it sends: drawn here on the live show and the slate, and
// by the playout itself on playlists, which are passed on as they are so they are only encoded once.
// Switching sources restarts the relay, which shows as a short (~2-4s) cut.

const checkEveryMs = 2000;
const retryDelayMs = 3000;

// The GGTV logo: a corner watermark on the feed, and centred on the off-air slate.
export const logoImage = join(dirname(fileURLToPath(import.meta.url)), "brand", "logo.png");

// H.264/AAC at 720p30 with 2s keyframes, the same shape as the playout and studio output.
const encode = [
  "-c:v", "libx264", "-preset", "veryfast", "-pix_fmt", "yuv420p",
  "-g", "60", "-keyint_min", "60", "-sc_threshold", "0",
  "-c:a", "aac", "-b:a", "128k", "-ar", "48000", "-ac", "2",
];

// Every source is fitted into a standard 1280x720 frame (black bars if its shape differs). Some TV
// decoders (Fire TV sticks) play the sound but show no picture for odd sizes like 1560x720, which
// an outside encoder sending a wider picture would otherwise produce.
export const frame = "scale=1280:720:force_original_aspect_ratio=decrease:force_divisible_by=2,pad=1280:720:(ow-iw)/2:(oh-ih)/2,setsar=1,fps=30";

// Where the logo goes, from the studio's Settings → Logo tab.
// position: top-left | top-right | bottom-left | bottom-right; size: % of the video width;
// opacity: 0-100; margin: % of the video width from the edges.
export const DEFAULT_LOGO = { enabled: true, position: "bottom-right", size: 13, opacity: 85, margin: 2.5 };

function overlayPosition({ position, margin }) {
  const m = Math.round((1280 * margin) / 100);
  const x = position.endsWith("left") ? `${m}` : `W-w-${m}`;
  const y = position.startsWith("top") ? `${m}` : `H-h-${m}`;
  return `x=${x}:y=${y}`;
}

// The logo picture (input number `input`) at its size and opacity, then drawn over the picture `base`.
export function logoFilter(input, { size, opacity }) {
  return `[${input}:v]scale=${Math.round((1280 * size) / 100)}:-1,format=rgba,colorchannelmixer=aa=${(opacity / 100).toFixed(2)}[logo]`;
}
export function logoOverlay(base, logoSettings) {
  return `[${base}][logo]overlay=${overlayPosition(logoSettings)}:shortest=1:format=yuv420`;
}

// Passes on a source that already has the right picture and logo, without encoding it again.
export function copyArgs(source, destination) {
  return [
    "-hide_banner", "-loglevel", "error", "-nostdin",
    "-rw_timeout", "10000000",
    "-i", source,
    "-map", "0:v", "-map", "0:a?", "-c", "copy",
    "-f", "flv", destination,
  ];
}

// Re-encodes the source with the logo drawn where the studio placed it.
export function relayArgs(source, destination, logoSettings = DEFAULT_LOGO) {
  if (!logoSettings.enabled) {
    return [
      "-hide_banner", "-loglevel", "error", "-nostdin",
      "-rw_timeout", "10000000",
      "-i", source,
      "-vf", frame,
      "-map", "0:v", "-map", "0:a?",
      ...encode, "-b:v", "3000k", "-maxrate", "3000k", "-bufsize", "6000k",
      "-f", "flv", destination,
    ];
  }
  return [
    "-hide_banner", "-loglevel", "error", "-nostdin",
    "-rw_timeout", "10000000",
    "-i", source,
    "-loop", "1", "-framerate", "1", "-i", logoImage,
    "-filter_complex", `${logoFilter(1, logoSettings)};[0:v]${frame}[base];${logoOverlay("base", logoSettings)}[v]`,
    "-map", "[v]", "-map", "0:a?",
    ...encode, "-b:v", "3000k", "-maxrate", "3000k", "-bufsize", "6000k",
    "-f", "flv", destination,
  ];
}

// The off-air screen: the logo centred on black, with silent audio.
export function slateArgs(destination) {
  return [
    "-hide_banner", "-loglevel", "error", "-nostdin",
    "-re", "-f", "lavfi", "-i", "color=c=black:s=1280x720:r=30",
    "-re", "-f", "lavfi", "-i", "anullsrc=r=48000:cl=stereo",
    "-loop", "1", "-framerate", "30", "-i", logoImage,
    "-filter_complex", "[2:v]scale=560:-1,format=rgba[logo];[0:v][logo]overlay=x=(W-w)/2:y=(H-h)/2:shortest=1:format=auto,format=yuv420p[v]",
    "-map", "[v]", "-map", "1:a",
    ...encode, "-tune", "stillimage", "-b:v", "400k",
    "-f", "flv", destination,
  ];
}

// Whether a stream is really being sent: true or false, or null if it couldn't be checked.
export function probeStream(url, ffmpegPath = "ffmpeg") {
  return new Promise((resolve) => {
    const child = spawn(ffmpegPath, [
      "-hide_banner", "-loglevel", "error", "-nostdin", "-rw_timeout", "8000000",
      "-i", url, "-frames:v", "1", "-f", "null", "-",
    ], { stdio: "ignore" });
    const timer = setTimeout(() => child.kill("SIGKILL"), 15000);
    child.on("error", () => {
      clearTimeout(timer);
      resolve(null);
    });
    child.on("close", (code) => {
      clearTimeout(timer);
      resolve(code === 0);
    });
  });
}

// onDrop(source) is called when the relay stops by itself. currentSource() returns the RTMP URL to relay, or null for the slate; logo() the logo settings.
// isFinished(source) says whether a source already carries the logo and only needs passing on.
export function startChannelOutput({ currentSource, isFinished = () => false, logo = () => DEFAULT_LOGO, publishUrl, onDrop = () => undefined, ffmpegPath = "ffmpeg" }) {
  let child = null;
  let running = undefined; // what the current ffmpeg is sending: source + logo settings
  let retry = null;
  let stopped = false;
  let status = { source: "starting", error: null, since: null };

  function launch(source, logoSettings, key) {
    clearTimeout(retry);
    running = key;
    const args = !source ? slateArgs(publishUrl())
      : isFinished(source) ? copyArgs(source, publishUrl())
        : relayArgs(source, publishUrl(), logoSettings);
    const proc = spawn(ffmpegPath, args, { stdio: ["ignore", "ignore", "pipe"] });
    child = proc;
    status = { source: source ? "relay" : "slate", error: null, since: new Date().toISOString() };
    let stderr = "";
    let failure = "";
    proc.stderr.on("data", (chunk) => {
      stderr = (stderr + chunk).slice(-2000);
    });
    proc.on("error", (error) => {
      failure = error.code === "ENOENT" ? "ffmpeg is not installed on the server" : error.message;
    });
    proc.on("close", (code) => {
      if (child !== proc) return; // replaced on purpose
      child = null;
      running = undefined;
      if (stopped) return;
      // Never log the stream key.
      const message = (failure || stderr.trim().split("\n").pop() || `ffmpeg exited with code ${code}`).replace(/key=[^&\s]+/g, "key=••••");
      status = { ...status, error: message };
      console.error(`Channel feed dropped: ${message}`);
      retry = setTimeout(tick, retryDelayMs);
      onDrop(source);
    });
  }

  function tick() {
    if (stopped) return;
    const wanted = currentSource();
    const logoSettings = logo();
    // A new logo placement restarts the relay (the slate always shows the logo centred,
    // and a finished source draws its own).
    const key = !wanted ? "slate" : isFinished(wanted) ? wanted : `${wanted}|${JSON.stringify(logoSettings)}`;
    if (child && key === running) return;
    if (child) {
      const old = child;
      child = null;
      old.kill("SIGTERM");
    }
    launch(wanted, logoSettings, key);
  }

  const timer = setInterval(tick, checkEveryMs);
  tick();

  return {
    refresh: tick,
    status: () => status,
    shutdown() {
      stopped = true;
      clearInterval(timer);
      clearTimeout(retry);
      child?.kill("SIGTERM");
    },
  };
}
