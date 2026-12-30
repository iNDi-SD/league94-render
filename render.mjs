// League 94's YouTube render job: takes the next waiting video from the site, makes it, and reports back.
// Everything private (the game, its files, the database) stays with the site: each job hands over 2-minute links.
//   SITE=https://www.league94.com RENDER_SECRET=… [FFMPEG=ffmpeg] [CHROMIUM=path] [WORK=./work] node render.mjs
// Weekly highlights: the week's teams as a wall of logos under the title, the wall
// splitting as the first game's cover slides in; each game's cover holding with its score, then sliding out over its
// highlight reel (the box score's clips and labels, the game-winning goal's moments at half speed); the next game's
// cover sliding in over the end of the last clip; a whoosh on every cover and reveal; the end screen (the wall again,
// the site's name and address), the theme fading out under it.
// Series Clips (the site's Clips tab): each play of a series its own short upright clip — at "Series Clips" below.
// To try things out:
//   PREVIEW="<league id> <week start> [shorts]": that week's video and Short 1 (or its Shorts alone), left in WORK — nothing
//     taken from the site's list, nothing told to it, nothing uploaded
//   ONLY=clips: takes Series Clips alone · PORTS=<folder>: plays that folder's gens.zip / snes.zip, not the site's
import { spawn } from 'node:child_process'
import { createReadStream } from 'node:fs'
import { appendFile, copyFile, mkdir, open, readFile, rename, rm, stat, writeFile } from 'node:fs/promises'
import { Readable } from 'node:stream'
import { join, resolve } from 'node:path'
import { pathToFileURL } from 'node:url'
import { gunzipSync } from 'node:zlib'
import { chromium } from 'playwright-core'

const SITE = process.env.SITE ?? 'https://www.league94.com'
const SECRET = process.env.RENDER_SECRET
const FFMPEG = process.env.FFMPEG ?? 'ffmpeg'
const WORK = resolve(process.env.WORK ?? 'work')
const PREVIEW = process.env.PREVIEW, ONLY = process.env.ONLY, PORTS = process.env.PORTS
if (!SECRET) throw new Error('RENDER_SECRET is not set.')

// The Genesis' frame rate, and the picture: the port's 1280 × 224 (either screen mode at whole pixels: its --video)
// made 4:3 as a TV shows it — whole pixels to 1280 × 1120, then evenly to 1440 × 1080 — on black, 16:9
const FPS = 53693175 / 896040
const VIDEO = ['-c:v', 'libx264', '-preset', 'veryfast', '-b:v', '4M', '-maxrate', '6M', '-bufsize', '8M', '-pix_fmt', 'yuv420p', '-r', String(FPS)]
const ROUGH = ['-c:v', 'libx264', '-preset', 'veryfast', '-crf', '12', '-pix_fmt', 'yuv420p', '-r', String(FPS)]   // (a piece encoded again after)
const AUDIO = ['-c:a', 'aac', '-b:a', '192k', '-ar', '48000', '-ac', '2']
const PICTURE = 'scale=1280:1120:flags=neighbor,scale=1440:1080:flags=area,pad=1920:1080:240:0:black'
const RAW_FRAME = 1280 * 224 * 3
const HOLD = 1.5
const MUSIC_VOLUME = 0.2    // the theme under everything, on a loop: never silent, the game's sound on top
const GAME_VOLUME = 0.25    // the game's own sound, brought down under the music (the user, 2026-12-15)
const TAIL = 2.5            // a goal's horn carried this long past its clip, fading out over what follows
const X_END = 5             // a Short's end screen, seconds
const X_POSTER = 0.25       // Short 1 opens on the YouTube thumbnail this long: X's and TikTok's preview is a video's first frame
const SHORT_PLAYS = 5       // every Short: this many plays
const NAMES = [[0x001, 'UP'], [0x002, 'DOWN'], [0x004, 'LEFT'], [0x008, 'RIGHT'], [0x010, 'B'], [0x020, 'C'], [0x040, 'A'], [0x080, 'START'], [0x100, 'Z'], [0x200, 'Y'], [0x400, 'X'], [0x800, 'MODE']]
const FOOTER = `Join Discord: https://discord.gg/g5w2jD56np
Play or watch at https://www.league94.com`

const log = (...a) => console.log(new Date().toISOString().slice(11, 19), ...a)

async function api(action, body = {}) {
  if (PREVIEW && action !== 'preview') return {}
  const res = await fetch(`${SITE}/api/youtube/render`, {
    method: 'POST', headers: { 'content-type': 'application/json', 'x-render-secret': SECRET }, body: JSON.stringify({ action, ...body }),
  })
  if (!res.ok) throw new Error(`site ${action}: ${res.status}`)
  return res.json()
}
async function download(url, file, headers) {
  const res = await fetch(url, { headers })
  if (!res.ok) throw new Error(`download ${file}: ${res.status}`)
  await writeFile(file, new Uint8Array(await res.arrayBuffer()))
}

// (any one step stopped after 10 minutes: a stall fails the video, with why, instead of holding the run for hours)
const STEP_LIMIT = 10 * 60_000
function run(cmd, args, { stdin } = {}) {
  const p = spawn(cmd, args, { stdio: [stdin ? 'pipe' : 'ignore', 'ignore', 'pipe'] })
  const done = new Promise((ok, fail) => {
    let err = ''
    const limit = setTimeout(() => { err += ' (stopped: over 10 minutes)'; p.kill() }, STEP_LIMIT)
    p.stderr.on('data', d => { err = (err + d).slice(-2000) })
    p.on('error', fail)
    p.on('close', code => { clearTimeout(limit); code === 0 ? ok() : fail(new Error(`${cmd.split(/[\\/]/).pop()} exited ${code}: ${err.trim().split('\n').slice(-3).join(' | ')}`)) })
  })
  return stdin ? { p, done } : done
}
const ffmpeg = args => run(FFMPEG, ['-loglevel', 'error', '-y', ...args])

// A finished video's sound brought to YouTube's own level (−14 LUFS), peaks held under −1 dB: YouTube plays it as it
// is, on every device (quieter, it was turned up by each player its own way — one Short much louder than the next,
// 2026-12-18). Measured, then the gain (the picture copied as it is).
const LOUDNESS = -14
async function louden(file) {
  let err = ''
  await new Promise((ok, fail) => {
    const p = spawn(FFMPEG, ['-hide_banner', '-nostats', '-i', file, '-vn', '-af', 'ebur128', '-f', 'null', '-'])
    p.stderr.on('data', d => { err = (err + d).slice(-4000) })
    p.on('error', fail)
    p.on('close', code => code === 0 ? ok() : fail(new Error('loudness measure failed')))
  })
  const now = Number(err.match(/Integrated loudness:\s+I:\s+(-?[\d.]+) LUFS/)?.[1])
  if (!Number.isFinite(now) || now < -70) return   // (silence: nothing to bring up)
  const out = file.replace(/\.mp4$/, '-loud.mp4')
  await ffmpeg(['-i', file, '-map', '0:v', '-map', '0:a', '-c:v', 'copy', '-af', `volume=${(LOUDNESS - now).toFixed(2)}dB,alimiter=limit=0.891:level=0`,
    ...AUDIO, '-movflags', '+faststart', out])
  await rename(out, file)
}
async function duration(file) {
  let out = ''
  await new Promise((ok, fail) => {
    const p = spawn(FFMPEG.replace(/ffmpeg(\.exe)?$/, 'ffprobe$1'), ['-v', 'error', '-show_entries', 'format=duration', '-of', 'csv=p=0', file])
    p.stdout.on('data', d => { out += d })
    p.on('error', fail)
    p.on('close', code => code === 0 ? ok() : fail(new Error('ffprobe failed')))
  })
  return Number(out.trim())
}

// highlights.bin (the site's lib/highlights.ts): "NHLH", the header's length, the header, then each clip's state — its
// difference from the clip before's (XOR; the first whole), gzipped — and its buttons (a Uint32 a frame)
function readHighlights(b) {
  if (b.subarray(0, 4).toString() !== 'NHLH') throw new Error('not a highlights file')
  const n = b.readUInt32LE(4), head = JSON.parse(b.subarray(8, 8 + n).toString())
  let at = 8 + n, prev = null
  return head.segments.map((s, i) => {
    const d = gunzipSync(b.subarray(at, at + s.state))
    const state = prev ? d.map((v, k) => v ^ (prev[k] ?? 0)) : d
    const pads = b.subarray(at + s.state, at + s.state + s.pads)
    at += s.state + s.pads
    prev = state
    return { kind: head.clips[i]?.kind ?? 'goal', start: s.start, frames: s.frames, state, pads: new Uint32Array(pads.buffer.slice(pads.byteOffset, pads.byteOffset + pads.length)) }
  })
}

// A clip's sound, built from the port's WAV (16-bit PCM, run TAIL seconds past the clip when it's a goal):
// - the slow part (the user: slowed sound "just sounds so bad"): no slowed sound, but each thing heard in it before
//   the goal — the shot, a post, found as a sudden rise in loudness — at normal speed where it happens in the slowed
//   picture; from the goal frame on, the real sound runs on unbroken at normal speed (the horn and the crowd), never
//   the clip's own sound after the slow part (it ran ahead of the picture: a whistle before its time)
// - a goal's horn carried past the clip's end and faded out over the next part (`tail`: mixed in by the final pass)
// slow: a…b and goal in seconds of the real clip; length: the clip's picture, in seconds. → { main, tail } as WAVs
function clipSound(wav, { slow, goal, length, tail }) {
  let p = 12, fmt = 0, data = 0, size = 0
  while (p + 8 <= wav.length) {
    const id = wav.toString('ascii', p, p + 4), n = wav.readUInt32LE(p + 4)
    if (id === 'fmt ') fmt = p + 8
    if (id === 'data') { data = p + 8; size = Math.min(n, wav.length - data); break }
    p += 8 + n + (n & 1)
  }
  const ch = wav.readUInt16LE(fmt + 2), rate = wav.readUInt32LE(fmt + 4)
  const pcm = new Int16Array(wav.buffer.slice(wav.byteOffset + data, wav.byteOffset + data + size - (size % (2 * ch))))
  const total = pcm.length / ch, at = s => Math.min(total, Math.round(s * rate))
  const L = Math.round(length * rate), T = Math.round(tail * rate)
  const out = new Int16Array((L + T) * ch)
  const ramp = Math.round(0.005 * rate)
  // (a piece of the real sound put at `to`, 5 ms in and out so nothing clicks — unless it runs on to the end)
  const put = (from, to, upTo, runsOn) => {
    const piece = pcm.slice(from * ch, Math.min(total, upTo) * ch), n = piece.length / ch
    for (let i = 0; i < Math.min(ramp, n); i++) for (let c = 0; c < ch; c++) {
      piece[i * ch + c] *= i / ramp
      if (!runsOn) piece[(n - 1 - i) * ch + c] *= i / ramp
    }
    out.set(piece.subarray(0, Math.max(0, out.length - to * ch)), to * ch)
  }
  if (!slow) out.set(pcm.subarray(0, Math.min(total, L + T) * ch))
  else {
    const A = at(slow[0]), B = at(slow[1]), G = goal != null && goal >= slow[0] && goal <= slow[1] ? at(goal) : null
    out.set(pcm.subarray(0, A * ch))
    // the moments: 10 ms steps far louder than the 100 ms before them (and loud at all), at least 120 ms apart
    const win = at(0.01), rms = [], until = G ?? B
    for (let i = A; i + win <= until; i += win) {
      let s = 0
      for (let j = i * ch; j < (i + win) * ch; j++) s += pcm[j] * pcm[j]
      rms.push(Math.sqrt(s / (win * ch)))
    }
    const moments = [A]
    rms.forEach((e, k) => {
      const before = rms.slice(Math.max(0, k - 10), k), avg = before.length ? before.reduce((x, y) => x + y) / before.length : e
      if (e > 800 && e > avg * 2.5 && A + k * win - moments.at(-1) > at(0.12)) moments.push(A + k * win)
    })
    if (G != null) moments.push(G)
    // each until the next, at twice its distance from the slow part's start; the last (the goal) runs on to the end
    moments.forEach((m, k) => put(m, A + 2 * (m - A), k + 1 < moments.length ? moments[k + 1] : total, k + 1 === moments.length))
  }
  // the tail: faded out over its length
  for (let i = 0; i < T; i++) for (let c = 0; c < ch; c++) out[(L + i) * ch + c] *= 1 - i / T
  const wavOf = pcmPart => {
    const head = Buffer.alloc(44)
    head.write('RIFF', 0); head.writeUInt32LE(36 + pcmPart.byteLength, 4); head.write('WAVEfmt ', 8)
    head.writeUInt32LE(16, 16); head.writeUInt16LE(1, 20); head.writeUInt16LE(ch, 22); head.writeUInt32LE(rate, 24)
    head.writeUInt32LE(rate * ch * 2, 28); head.writeUInt16LE(ch * 2, 32); head.writeUInt16LE(16, 34)
    head.write('data', 36); head.writeUInt32LE(pcmPart.byteLength, 40)
    return Buffer.concat([head, Buffer.from(pcmPart.buffer, pcmPart.byteOffset, pcmPart.byteLength)])
  }
  return { main: wavOf(out.subarray(0, L * ch)), tail: T ? wavOf(out.subarray(L * ch)) : null }
}

// Each console's port: its clips' frame rate, its program, its YouTube tag, and how it plays a clip — the clip's state
// loaded, its buttons pressed, `frames` frames from the recording's count, every picture to `raw` (1280 × 224, the
// --video both ports write) and the sound to `wav` — and where the puck and players are in each to `track` (--track),
// when it's asked for. The video itself runs at the Genesis' rate (FPS): a SNES clip's
// 60.1 frames a second are fitted to it.
const CONSOLES = {
  gens: {
    fps: FPS, exe: 'nhl94', tag: 'Sega Genesis',
    async play(port, rom, dir, seg, item, frames, raw, wav, track) {
      const state = join(dir, 'clip.state'), [p1, p2] = scripts(seg)
      await Promise.all([writeFile(state, seg.state), writeFile(join(dir, 'p1.txt'), p1), writeFile(join(dir, 'p2.txt'), p2)])
      await run(port, ['--headless', '--rom', rom, '--load-state', state, '--input', join(dir, 'p1.txt'), '--input2', join(dir, 'p2.txt'),
        '--frames', String(frames + rejoined(seg)), '--wav', wav, '--video', raw, ...(track ? ['--track', track] : [])])
    },
  },
  snes: {
    fps: 21477272 / (262 * 1364), exe: 'nhl94s', tag: 'Super Nintendo',
    // (the game's setup as the play carries it — snes94's states hold none; its buttons as a session's log, which
    // snes94 takes as frame F's at the end of frame F - 1: the recording's frame j as start + j + 2, checked on a real
    // game-winning goal; the sound is raw 32040 Hz stereo, made a WAV)
    async play(port, rom, dir, seg, item, frames, raw, wav, track) {
      const state = join(dir, 'clip.state'), pads = join(dir, 'pads.txt'), pcm = join(dir, 'clip.pcm'), lines = []
      let last = -1
      seg.pads.forEach((p, j) => {
        if (p === last) return
        last = p
        lines.push(`${seg.start + j + 2} ${(p & 0xFFFF).toString(16)} ${(p >>> 16).toString(16)} 0 0 0`)
      })
      await Promise.all([writeFile(state, seg.state), writeFile(pads, lines.join('\n') + '\n')])
      await run(port, [rom, ...(item.args ?? []), '--load-state', state, '--pads-log', pads, '--frames', String(frames), '--pcm', pcm, '--video', raw, ...(track ? ['--track', track] : [])])
      const data = await readFile(pcm), head = Buffer.alloc(44)
      head.write('RIFF', 0); head.writeUInt32LE(36 + data.length, 4); head.write('WAVEfmt ', 8)
      head.writeUInt32LE(16, 16); head.writeUInt16LE(1, 20); head.writeUInt16LE(2, 22); head.writeUInt32LE(32040, 24)
      head.writeUInt32LE(32040 * 4, 28); head.writeUInt16LE(4, 32); head.writeUInt16LE(16, 34); head.write('data', 36); head.writeUInt32LE(data.length, 40)
      await writeFile(wav, Buffer.concat([head, data]))
      await rm(pcm)
    },
  },
}

// gens94 stops (--frames) by the game's own frame count, which after a rejoin runs on from before the drop while the
// recording's starts afresh: how far ahead it is (0 without a rejoin). A state: "MDRS", its version, then sections (tag,
// size, bytes); the count is the last of the five u64s after the NHL section's first 12 bytes
function rejoined({ state, start }) {
  const b = Buffer.from(state.buffer, state.byteOffset, state.length)
  let at = 8
  while (b.toString('latin1', at, at + 4) !== 'NHL ') at += 8 + b.readUInt32LE(at + 4)
  return Number(b.readBigUInt64LE(at + 8 + 12 + 32)) - start
}

// A clip's buttons as gens94's scripts (FRAME:BUTTONS, changes only, by the console's frame)
function scripts(seg) {
  const out = [[], []], last = [-1, -1]
  seg.pads.forEach((p, j) => [0, 1].forEach(k => {
    const v = (p >>> (16 * k)) & 0xFFFF
    if (v === last[k]) return
    last[k] = v
    out[k].push(`${seg.start + j}:${NAMES.filter(([bit]) => v & bit).map(([, n]) => n).join('+')}`)
  }))
  return out.map(s => s.join('\n') + '\n')
}

// The scene page (scene.html) in a headless browser, drawn at 1920 × 1080
// (upright: 1080 × 1920, the vertical cut's — the scene page draws its upright layouts at that shape)
async function scenes(job, upright = false) {
  const browser = await chromium.launch(process.env.CHROMIUM ? { executablePath: process.env.CHROMIUM } : {})
  const page = await browser.newPage({ viewport: upright ? { width: 540, height: 960 } : { width: 960, height: 540 }, deviceScaleFactor: 2 })
  await page.goto(pathToFileURL(resolve('scene.html')).href)
  await page.evaluate(j => window.setup(j), job)
  const lengths = await page.evaluate(() => window.lengths)
  // (one at a time: Series Clips are made a few at once, all drawn on the one page)
  let last = Promise.resolve()
  const shot = (scene, game, t, clear) => {
    const mine = last.then(async () => {
      await page.evaluate(([s, g, x]) => window.shot(s, g, x), [scene, game, t])
      return page.screenshot({ type: 'png', omitBackground: clear })
    })
    last = mine.catch(() => {})
    return mine
  }
  return { lengths, shot, size: upright ? '1080:1920' : '1920:1080', close: () => browser.close() }
}
// A scene's frames as PNG files (transparent around the cover: laid over a clip)
async function overlay(sc, scene, game, dir) {
  await mkdir(dir, { recursive: true })
  const n = Math.round(sc.lengths[scene] * FPS)
  for (let f = 0; f < n; f++) await writeFile(join(dir, `${String(f).padStart(3, '0')}.png`), await sc.shot(scene, game, f / FPS, true))
  return join(dir, '%03d.png')
}

// One clip: played in the port (picture and sound), its label in the corner, the game-winning goal's moments slowed;
// a cover sliding out over its start (reveal) and / or the next one sliding in over its end (cover), each with a whoosh.
// A goal's clip is played TAIL seconds further for its horn, returned as a faded tail to lay over what follows.
async function clip(dir, con, port, rom, seg, item, label, whoosh, out, { reveal, cover } = {}) {
  const raw = join(dir, 'clip.rgb'), wav = join(dir, 'clip.wav'), CLIP_FPS = con.fps
  const extra = item.goal != null ? Math.round(TAIL * CLIP_FPS) : 0
  await con.play(port, rom, dir, seg, item, seg.start + seg.frames + extra, raw, wav)
  const frames = (await stat(raw)).size / RAW_FRAME - extra
  // (the slow part ends at least half a second before the clip does: a goal late in a short clip puts its window at or
  // past the end, and an empty piece after it — no sound left — stalls ffmpeg for good)
  const slowEnd = item.slow ? Math.min(item.slow[1], frames - 30) : 0
  const slow = item.slow && slowEnd > item.slow[0] ? [item.slow[0], slowEnd] : null
  const length = (frames + (slow ? slow[1] - slow[0] : 0)) / CLIP_FPS

  // Two passes when it has a cover: the clip itself (slow motion, label), then the covers and whooshes laid on that —
  // slow motion's split-and-join and timed overlays in one graph can stall ffmpeg for good
  const base = reveal || cover ? join(dir, 'base.mp4') : out
  // the sound (clipSound): this clip's, as long as its picture, and a goal's horn running on as a faded tail
  const sound = clipSound(await readFile(wav), { slow: slow && [slow[0] / CLIP_FPS, slow[1] / CLIP_FPS], goal: item.goal != null ? item.goal / CLIP_FPS : null, length, tail: extra ? TAIL : 0 })
  await writeFile(wav, sound.main)
  const tail = sound.tail && `${out}.tail.wav`
  if (tail) await writeFile(tail, sound.tail)
  let graph
  if (slow) {
    // (the picture: before, the slow part at half speed, after)
    const [s0, s1] = slow
    graph = `[0:v]trim=end_frame=${frames},${PICTURE},split=3[v1][v2][v3];[v1]trim=end_frame=${s0},setpts=PTS-STARTPTS[x1];[v2]trim=start_frame=${s0}:end_frame=${s1},setpts=2*(PTS-STARTPTS)[x2];` +
      `[v3]trim=start_frame=${s1},setpts=PTS-STARTPTS[x3];[x1][x2][x3]concat=n=3:v=1:a=0[pic];[1:a]anull[game]`
  } else graph = `[0:v]trim=end_frame=${frames},${PICTURE}[pic];[1:a]anull[game]`
  // (top-left of the picture, over the crowd — the game's own clock and score boxes are in its bottom corners; drawn full
  // size, see-through around it)
  graph += `;[pic][2:v]overlay=0:0:shortest=1[v]`
  // (the game's sound eased in, and out unless its horn runs on into what follows)
  graph += `;[game]volume=${GAME_VOLUME},afade=t=in:d=0.2${tail ? '' : `,afade=t=out:st=${Math.max(0, length - 0.4)}:d=0.4`}[eased]`
  await ffmpeg(['-f', 'rawvideo', '-pix_fmt', 'rgb24', '-s', '1280x224', '-framerate', String(CLIP_FPS), '-i', raw, '-i', wav, '-loop', '1', '-i', label,
    '-filter_complex', graph, '-map', '[v]', '-map', '[eased]',
    ...(base === out ? VIDEO : ROUGH), ...AUDIO, base])
  await Promise.all([rm(raw), rm(wav)])
  if (base !== out) await covers(base, length, whoosh, { reveal, cover }, out)
  return tail
}

// A clip's covers laid on it (reveal: sliding out over its start; cover: the next one in over its end), each with its whoosh
async function covers(base, length, whoosh, { reveal, cover }, out) {
  const coverAt = Math.max(0, length - cover?.length)
  const inputs = ['-i', base], whooshes = []
  let g = '', v = '0:v', n = 1
  // (-reinit_filter 0: the browser saves a frame with nothing see-through as a PNG without alpha; that change mid-way
  // rebuilt the filters, restarting the cover's padding — a three-frame flash of the clip as the cover closed)
  if (reveal) {
    inputs.push('-reinit_filter', '0', '-framerate', String(FPS), '-i', reveal.frames)
    g += `[${v}][${n++}:v]overlay=0:0:eof_action=pass[rev];`
    v = 'rev'
    whooshes.push(0)
  }
  if (cover) {
    // (started late by transparent frames in the graph: every input starts at 0)
    inputs.push('-reinit_filter', '0', '-framerate', String(FPS), '-i', cover.frames)
    // (its last, closed frame held on past the clip's end)
    g += `[${n++}:v]format=rgba,tpad=start_duration=${coverAt}:color=black@0:stop_mode=clone:stop_duration=2[cv];[${v}][cv]overlay=0:0[cov];`
    v = 'cov'
    whooshes.push(coverAt)
  }
  whooshes.forEach(() => inputs.push('-i', whoosh))
  g += whooshes.map((t, i) => `[${n + i}:a]adelay=${Math.round(t * 1000)}:all=1[w${i}];`).join('') +
    `[0:a]${whooshes.map((_, i) => `[w${i}]`).join('')}amix=inputs=${whooshes.length + 1}:duration=first:normalize=0[mix]`
  await ffmpeg([...inputs, '-filter_complex', g, '-map', `[${v}]`, '-map', '[mix]', '-t', String(length), ...VIDEO, ...AUDIO, out])
  await rm(base)
}

// ── Series Clips ──
// A play in the Series Clips' look (signed off 2026-12-23): at full speed, then again as a slow-motion replay moving in
// on the action — the puck, or the player hurt — inside the scene page's "play" scene; the score changes as the goal
// goes in, and a soft dark sweep with the team's colour in it crosses the picture as the replay starts.
const PLAY_UPRIGHT = { w: 1080, h: 810, x: 0, y: 444, W: 1080, H: 1920 }   // (the picture's place, as scene.html leaves it open)
const LEAD = 90, AFTER = 36   // the replay, in the clip's frames: from this long before the moment to this long after it, at half speed
const ZOOM = 2.1, ZOOM_IN = 50   // how close it moves in, over its first frames
const CLIP_END = 1.6          // a clip's end card, seconds (the sound fading out under it)

// The port's --track, read: where the view, the puck and the players are in each picture, and the moment to replay —
// a goal's own frame; a post, the middle of its clip (it's recorded 2 seconds either side); an injury, the player going
// down; a penalty shot that didn't go in, the puck reaching the net (NET_Y up the ice). at(k): the picture's place (of
// 256 × 224) to look at in frame k, half frames too, moving smoothly.
const NET_Y = 225
function action(bytes, kind, goal, frames) {
  const t = new Int16Array(bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.length - bytes.length % 82)), rows = t.length / 41
  // (a picture shows where things were a frame before)
  const row = k => Math.min(rows - 1, Math.max(0, k - 1)) * 41
  const place = (r, x, y, z) => [128 + x - t[r], 112 - (y - t[r + 1]) - 1.5 * z]
  let moment = goal, who = -1
  if (kind === 'injury') {
    for (let k = 0; k < frames && who < 0; k++) for (let i = 0; i < 12; i++) if (t[row(k) + 7 + i * 3]) { who = i; moment = k; break }
  } else if (kind === 'penalty-shot') {
    // (from when the puck is put at centre ice: until then it lies where the play before ended, often by a net)
    let far = 0, ready = false
    for (let k = 0; k < frames; k++) {
      const y = Math.abs(t[row(k) + 3])
      if (!(ready ||= y < NET_Y / 4)) continue
      if (y > far) { far = y; moment = k }
      if (y >= NET_Y) break
    }
  }
  const spot = k => { const r = row(k); return who < 0 ? place(r, t[r + 2], t[r + 3], t[r + 4]) : place(r, t[r + 5 + who * 3], t[r + 6 + who * 3], 0) }
  const at = k => {
    let w = 0, x = 0, y = 0
    for (let d = -27; d <= 27; d++) { const e = Math.exp(-d * d / 162), p = spot(Math.round(k + d)); w += e; x += e * p[0]; y += e * p[1] }
    return [x / w, y / w]
  }
  return { moment: Math.min(frames - 1, moment ?? Math.floor(frames / 2)), at }
}
// A part of the port's picture (x, y, w, h: of 1280 × 1120, its true shape) drawn at W × H, every pixel the average of
// what it covers: sharp close up, smooth at full size
function drawPart(src, x, y, w, h, W, H, out) {
  const spans = (from, size, n, max) => Array.from({ length: n }, (_, i) => {
    const a = from + i * size / n, b = a + size / n, first = Math.floor(a), last = Math.min(max - 1, Math.ceil(b) - 1), of = []
    for (let p = first; p <= last; p++) of.push([Math.min(max - 1, Math.max(0, p)), (Math.min(b, p + 1) - Math.max(a, p)) / (b - a)])
    return of
  })
  const cols = spans(x, w, W, 1280), lines = spans(y / 5, h / 5, H, 224), rowOf = {}
  const wide = r => rowOf[r] ??= (() => {
    const o = new Float32Array(W * 3)
    for (let X = 0, q = 0; X < W; X++, q += 3) for (const [p, e] of cols[X]) {
      const s = (r * 1280 + p) * 3
      o[q] += src[s] * e; o[q + 1] += src[s + 1] * e; o[q + 2] += src[s + 2] * e
    }
    return o
  })()
  for (let Y = 0; Y < H; Y++) {
    const [[r0, e0], second] = lines[Y], a = wide(r0), base = Y * W * 3
    if (!second) for (let q = 0; q < W * 3; q++) out[base + q] = a[q] + 0.5
    else { const b = wide(second[0]), e1 = second[1]; for (let q = 0; q < W * 3; q++) out[base + q] = a[q] * e0 + b[q] * e1 + 0.5 }
  }
}
// A PNG's pixels (RGBA)
async function pixels(png) {
  const raw = `${png}.rgba`
  await ffmpeg(['-i', png, '-f', 'rawvideo', '-pix_fmt', 'rgba', raw])
  const b = await readFile(raw)
  await rm(raw)
  return b
}
// A see-through picture (RGBA, w wide) laid on a frame (RGB, W wide) at x, y
function lay(frame, W, img, w, h, x, y) {
  for (let Y = 0; Y < h; Y++) for (let X = 0; X < w; X++) {
    const s = (Y * w + X) * 4, a = img[s + 3]
    if (!a) continue
    const d = ((y + Y) * W + x + X) * 3, b = 255 - a
    frame[d] = (img[s] * a + frame[d] * b) / 255; frame[d + 1] = (img[s + 1] * a + frame[d + 1] * b) / 255; frame[d + 2] = (img[s + 2] * a + frame[d + 2] * b) / 255
  }
}
// The replay's sweep on the picture, its middle at `mid` (the scene page draws it at half its width: every pixel twice)
function laySweep(frame, W, img, { x, y, w, h }, mid) {
  for (let Y = 0; Y < h; Y++) for (let X = 0; X < w; X++) {
    const from = Math.floor(w / 2 + (X - mid) / 2)
    if (from < 0 || from >= w) continue
    const s = (Y * w + from) * 4, a = img[s + 3]
    if (!a) continue
    const d = ((y + Y) * W + x + X) * 3, b = 255 - a
    frame[d] = (img[s] * a + frame[d] * b) / 255; frame[d + 1] = (img[s + 1] * a + frame[d + 1] * b) / 255; frame[d + 2] = (img[s + 2] * a + frame[d + 2] * b) / 255
  }
}
// The picture's own part of a full-size scene (RGBA)
function window94(img, { x, y, w, h, W }) {
  const out = Buffer.allocUnsafe(w * h * 4)
  for (let Y = 0; Y < h; Y++) img.copy(out, Y * w * 4, ((y + Y) * W + x) * 4, ((y + Y) * W + x + w) * 4)
  return out
}
// Each frame is put together here and handed to ffmpeg whole, with sound exactly as long as the picture: ffmpeg made to
// end by -t over endless silence (apad) never quits about one time in a hundred (2026-12-23: 2 of 186 runs; 0 of 336
// without).
// `view`: the scene page's game for it (its words, sides and score before and after); `card`: the end card's frames
// (pixels), on the last picture (a clip); `tail`: the sound carried this long past the picture, given back as its own file (a video's
// play); volume: the game's sound. → { length, tail }
async function playClip94(ctx, sc, dir, seg, play, view, shape, out, { card, tail = 0, volume = 1, codec = VIDEO } = {}) {
  await mkdir(dir, { recursive: true })
  const { con, port, rom } = ctx, fps = con.fps, raw = join(dir, 'clip.rgb'), wav = join(dir, 'clip.wav'), trackFile = join(dir, 'clip.track')
  const N = seg.frames, more = Math.round(TAIL * fps)
  await con.play(port, rom, dir, seg, play, seg.start + N + more, raw, wav, trackFile)
  const frames = Math.min(N, Math.floor((await stat(raw)).size / RAW_FRAME))
  // (a goal recorded before its frame was: about where it goes in)
  const { moment, at } = action(await readFile(trackFile), seg.kind, seg.kind === 'goal' ? play.goal ?? 158 : null, frames)
  // (a fight's clip is its own ending: no replay)
  const from = Math.max(0, moment - LEAD), to = seg.kind === 'fight' ? from : Math.min(frames, moment + AFTER)
  const again = (to - from) * 2, shown = frames + again, length = shown / fps, hold = card ? Math.round(CLIP_END * fps) : 0

  // the pictures around it: before the goal, after it, the replay
  const drawn = async (scene, game) => {
    const f = join(dir, 'scene.png')
    await writeFile(f, await sc.shot(scene, game, 0, true))
    return pixels(f)
  }
  const around = async (score, replay) => {
    const img = await drawn('play', { ...view, score, replay }), frame = Buffer.alloc(shape.W * shape.H * 3)
    lay(frame, shape.W, img, shape.W, shape.H, 0, 0)
    return { frame, over: replay ? window94(img, shape) : null }   // (over: what's on the picture itself, the REPLAY tag)
  }
  const before = await around(view.before, false), after = await around(view.after, false), replay = again ? await around(view.after, true) : null
  const band = again ? window94(await drawn('wipe', { who: view.side ? view[view.side] : null }), shape) : null
  const swap = seg.kind === 'goal' ? moment : 0

  // the sound: the play's, then the replay's (clipSound: nothing slowed), running on under the end card or as the tail
  const w = wavData(await readFile(wav)), cut = k => Math.min(w.pcm.length, Math.round(k / fps * w.rate) * w.ch * 2)
  const wavOf = pcm => Buffer.concat([wavHead(w.ch, w.rate, pcm.length), pcm])
  const over = card ? CLIP_END : tail, sound = again
    ? clipSound(wavOf(w.pcm.subarray(cut(from))), { slow: [0, (to - from) / fps], goal: (moment - from) / fps, length: again / fps, tail: over })
    : { main: null, tail: over ? clipSound(wavOf(w.pcm.subarray(cut(frames))), { length: 0, tail: over }).tail : null }
  const total = length + hold / fps, whole = Buffer.alloc(Math.round(total * w.rate) * w.ch * 2)
  Buffer.concat([w.pcm.subarray(0, cut(frames)), ...(sound.main ? [wavData(sound.main).pcm] : []), ...(card ? [wavData(sound.tail).pcm] : [])]).copy(whole)
  await writeFile(wav, wavOf(whole))
  const tailFile = !card && sound.tail ? `${out}.tail.wav` : null
  if (tailFile) await writeFile(tailFile, sound.tail)

  const { p, done } = run(FFMPEG, ['-loglevel', 'error', '-y', '-f', 'rawvideo', '-pix_fmt', 'rgb24', '-s', `${shape.W}x${shape.H}`, '-framerate', String(fps), '-i', '-', '-i', wav,
    '-map', '0:v', '-map', '1:a', '-af', `volume=${volume},afade=t=in:d=0.1${card || tailFile ? '' : `,afade=t=out:st=${Math.max(0, length - 0.4)}:d=0.4`}`,
    ...codec, ...AUDIO, '-movflags', '+faststart', out], { stdin: true })
  p.stdin.on('error', () => {})   // (ffmpeg stopping early says why itself: `done`)
  const { x: px, y: py, w: pw, h: ph, W } = shape, picture = Buffer.alloc(pw * ph * 3)
  const file = await open(raw), src = Buffer.alloc(RAW_FRAME), sweep = 0.55 * fps, sweepAt = frames - 0.3 * fps
  let read = -1, last
  try {
    for (let i = 0; i < shown + hold; i++) {
      let frame
      if (i < shown) {
        const j = i - frames, k = j < 0 ? i : from + j / 2, f = Math.floor(k), scene = j >= 0 ? replay : i < swap ? before : after
        if (f !== read) { await file.read(src, 0, RAW_FRAME, f * RAW_FRAME); read = f }
        const e = j < 0 ? 0 : Math.min(1, j / ZOOM_IN), z = 1 + (ZOOM - 1) * e * e * (3 - 2 * e), w = 1280 / z, h = 1120 / z
        const [x, y] = j < 0 ? [0, 0] : at(k), inside = (c, size, max) => Math.min(max - size, Math.max(0, c * 5 - size / 2))
        drawPart(src, inside(x, w, 1280), inside(y, h, 1120), w, h, pw, ph, picture)
        frame = Buffer.from(scene.frame)
        for (let Y = 0; Y < ph; Y++) picture.copy(frame, ((py + Y) * W + px) * 3, Y * pw * 3, (Y + 1) * pw * 3)
        if (scene.over) lay(frame, W, scene.over, pw, ph, px, py)
        // the sweep crossing, from past the left edge to past the right
        const s = (i - sweepAt) / sweep
        if (band && s >= 0 && s <= 1) laySweep(frame, W, band, shape, Math.round((0.5 + (s * s * (3 - 2 * s) * 2 - 1) * 1.3) * pw))
        last = frame
      } else {
        frame = Buffer.from(last)
        lay(frame, W, card[Math.min(card.length - 1, i - shown)], W, shape.H, 0, 0)
      }
      if (!p.stdin.write(frame)) await Promise.race([new Promise(ok => p.stdin.once('drain', ok)), done])
    }
  } finally { await file.close() }
  p.stdin.end()
  await done
  await Promise.all([rm(raw), rm(wav), rm(trackFile)])
  return { length: total, tail: tailFile }
}

// The clips picked from a series: each its own file, sent to the site as it's done (the Clips tab plays and downloads it
// at once). A few at a time: the drawing is one thread each.
const AT_ONCE = 3
async function seriesClips(job) {
  log(`${job.name} · ${job.plays.length} clips`)
  const ctx = await setup(job, job.games.map(g => [g.highlights, `${g.id}.bin`])), { dir } = ctx
  const tell = (action, body = {}) => api(action, { id: job.id, kind: 'clips', ...body })
  const send = async (n, file, body) => {
    const { url } = await tell('file', { n, size: (await stat(file)).size })
    const put = await fetch(url, { method: 'PUT', headers: { 'content-length': String((await stat(file)).size) }, body: Readable.toWeb(createReadStream(file)), duplex: 'half' })
    if (!put.ok) throw new Error(`clip ${n} not saved: R2 said ${put.status}`)
    await tell('saved', { n, ...body })
  }
  const sc = await scenes({ league: job.league.name }, true)
  try {
    const card = [], folder = join(dir, 'clips')
    await mkdir(folder, { recursive: true })
    await overlay(sc, 'card', 0, join(dir, 'card'))
    for (let f = 0; f < Math.round(sc.lengths.card * FPS); f++) card.push(await pixels(join(dir, 'card', `${String(f).padStart(3, '0')}.png`)))
    const games = new Map(job.games.map(g => [g.id, g])), segs = {}, total = job.plays.length, queue = [...job.plays]
    for (const g of job.games) segs[g.id] = readHighlights(await readFile(join(dir, `${g.id}.bin`)))
    let done = 0
    // (the site is told one thing at a time: its count stays in order)
    let line = Promise.resolve()
    const inLine = f => { const mine = line.then(f); line = mine.catch(() => {}); return mine }
    await tell('progress', { progress: `Clip 1 of ${total}`, pct: 0 })
    await Promise.all(Array.from({ length: AT_ONCE }, async () => {
      for (let play; (play = queue.shift());) {
        const g = games.get(play.game_id), out = join(folder, play.file)
        // (a playoff series: its round and game, and the games won going into it for the score; season games: the league)
        const view = { top: job.round ? `${job.round} · Game ${play.game}` : job.league.name, away: g.away, home: g.home, side: play.side, label: play.label, player: play.player, before: g.wins ?? play.before, after: g.wins ?? play.after }
        try {
          await tell('making', { n: play.n })
          await playClip94(ctx, sc, join(dir, `c${play.n}`), segs[g.id][play.clip], { ...play, args: g.args }, view, PLAY_UPRIGHT, out, { card })
          await louden(out)
          await inLine(async () => {
            await send(play.n, out, { duration: Math.round(await duration(out)) })
            done++
            log(`clip ${done}/${total}: ${play.file}`)
            if (done < total) await tell('progress', { progress: `Clip ${done + 1} of ${total}`, pct: Math.round(done / total * 100) })
          })
        } catch (err) { queue.length = 0; throw err }   // (one that can't be made stops the rest)
      }
    }))
    await tell('finish', { status: 'ready' })
  } finally { await sc.close() }
}

// A still picture for some seconds, with silence
const still = (png, seconds, out) => ffmpeg(['-loop', '1', '-framerate', String(FPS), '-t', String(seconds), '-i', png, '-f', 'lavfi', '-t', String(seconds), '-i', 'anullsrc=r=48000:cl=stereo',
  ...VIDEO, ...AUDIO, '-shortest', out])

// A sound made exactly this long, silence after it if it's shorter: never endless silence (a bare apad) cut by -t, which
// leaves ffmpeg running about one time in a hundred (playClip94)
const exactly = seconds => `apad=whole_dur=${seconds},atrim=end=${seconds}`

// The intro: the scene page's frames straight into ffmpeg, a whoosh as the first cover slides in.
// next: two teams only — the part that follows it: the two sides part onto its first picture, no cover between (the
// user, 2026-12-30: the same two teams again looked wrong). from: start this far in (a Top 10's title is there at once)
async function intro(sc, whoosh, out, { next = null, from = 0 } = {}) {
  const start = Math.round(from * FPS), n = Math.round(sc.lengths.intro * FPS) - start, under = `${out}.next.png`
  if (next) await ffmpeg(['-i', next, '-frames:v', '1', '-update', '1', under])
  const { p, done } = run(FFMPEG, ['-loglevel', 'error', '-y', ...(next ? ['-reinit_filter', '0'] : []), '-f', 'image2pipe', '-c:v', 'png', '-framerate', String(FPS), '-i', '-', '-i', whoosh,
    ...(next ? ['-loop', '1', '-framerate', String(FPS), '-i', under] : []),
    '-filter_complex', `${next ? `[2:v]scale=${sc.size},format=rgba[bg];[bg][0:v]overlay=0:0:shortest=1` : '[0:v]null'}[v];[1:a]adelay=${Math.round((sc.lengths.whoosh - from) * 1000)}:all=1,${exactly(n / FPS)}[a]`,
    '-map', '[v]', '-map', '[a]', ...VIDEO, ...AUDIO, out], { stdin: true })
  for (let f = 0; f < n; f++) {
    if (!p.stdin.write(await sc.shot('intro', 0, (start + f) / FPS, !!next))) await new Promise(ok => p.stdin.once('drain', ok))
  }
  p.stdin.end()
  await done
}

// The end screen: the wall flying back in over the last clip's final frame, the
// site's name landing, held, then a fade to black; a whoosh as the wall closes. Only its moves are drawn frame by frame:
// the rest is their last frame again.
async function endScreen(sc, last, whoosh, out, seconds = sc.lengths.end) {
  const lastFrame = `${out}.last.png`
  await ffmpeg(['-sseof', '-0.1', '-i', last, '-frames:v', '1', '-update', '1', lastFrame])
  const n = Math.round(seconds * FPS), moving = Math.round(sc.lengths.endMoves * FPS)
  const { p, done } = run(FFMPEG, ['-loglevel', 'error', '-y', '-loop', '1', '-framerate', String(FPS), '-i', lastFrame,
    '-reinit_filter', '0', '-f', 'image2pipe', '-c:v', 'png', '-framerate', String(FPS), '-i', '-', '-i', whoosh,
    '-filter_complex', `[0:v]scale=${sc.size},format=rgba[bg];[bg][1:v]overlay=0:0:shortest=1,fade=t=out:st=${seconds - 1}:d=1[v];[2:a]${exactly(n / FPS)}[a]`,
    '-map', '[v]', '-map', '[a]', ...VIDEO, ...AUDIO, out], { stdin: true })
  let frame
  for (let f = 0; f < n; f++) {
    if (f < moving) frame = await sc.shot('end', 0, f / FPS, true)
    if (!p.stdin.write(frame)) await new Promise(ok => p.stdin.once('drain', ok))
  }
  p.stdin.end()
  await done
}

// The parts joined, then the theme looped under the whole thing (fading out over the last 3 seconds) and the goals'
// horns laid over what follows them (the picture copied as it is, only the sound made again). → the file, and `at`:
// where part i starts, in seconds
async function finishVideo(dir, name, parts, tails) {
  const lengths = await Promise.all(parts.map(duration))
  const at = i => lengths.slice(0, i).reduce((x, y) => x + y, 0)
  const list = join(dir, `${name}-parts.txt`), joined = join(dir, `${name}-joined.mp4`), file = join(dir, `${name}.mp4`)
  await writeFile(list, parts.map(p => `file '${p.replaceAll('\\', '/')}'`).join('\n'))
  await ffmpeg(['-f', 'concat', '-safe', '0', '-i', list, '-c', 'copy', joined])
  const horns = tails.map((t, i) => `[${i + 2}:a]volume=${GAME_VOLUME},adelay=${Math.round(at(t.after) * 1000)}:all=1[h${i}];`).join('')
  await ffmpeg(['-i', joined, '-stream_loop', '-1', '-i', join(dir, 'music.mp3'), ...tails.flatMap(t => ['-i', t.file]), '-filter_complex',
    // (a limiter last: a whoosh, a goal's roar and the music together would clip)
    `${horns}[1:a]aresample=48000,volume=${MUSIC_VOLUME},afade=t=out:st=${(at(parts.length) - 3).toFixed(2)}:d=3[m];[0:a][m]${tails.map((_, i) => `[h${i}]`).join('')}amix=inputs=${tails.length + 2}:duration=first:normalize=0,alimiter=limit=0.89:level=0[a]`,
    '-map', '0:v', '-map', '[a]', '-c:v', 'copy', ...AUDIO, '-movflags', '+faststart', file])
  await louden(file)
  return { file, at }
}

const range = (start, end) => {
  const f = (d, o) => new Date(`${d}T12:00:00Z`).toLocaleDateString('en-US', { timeZone: 'UTC', ...o })
  return `${f(start, { month: 'short', day: 'numeric' })}–${f(end, start.slice(5, 7) === end.slice(5, 7) ? { day: 'numeric' } : { month: 'short', day: 'numeric' })}`
}
const clock = s => { s = Math.floor(s); const h = Math.floor(s / 3600), m = Math.floor(s / 60) % 60, x = String(s % 60).padStart(2, '0'); return h ? `${h}:${String(m).padStart(2, '0')}:${x}` : `${m}:${x}` }

// A job's work folder (its own each run: a video from an earlier run may still be open) with everything downloaded
// first — the port, the ROM, the music and `files` ([link, name]) — the port unpacked, and the whoosh made
async function setup(job, files) {
  const dir = join(WORK, `${job.id}-${Date.now()}`)
  await mkdir(dir, { recursive: true })
  const con = CONSOLES[job.console ?? 'gens'], rom = join(dir, job.console === 'snes' ? 'rom.smc' : 'rom.bin')
  await Promise.all([
    PORTS ? copyFile(join(PORTS, `${job.console ?? 'gens'}.zip`), join(dir, 'port.zip')) : download(job.port, join(dir, 'port.zip')),
    download(job.rom, rom), ...(job.music ? [download(job.music, join(dir, 'music.mp3'))] : []),
    ...files.map(([url, name]) => download(url, join(dir, name))),
  ])
  await run('tar', ['-xf', join(dir, 'port.zip'), '-C', dir])
  const port = join(dir, process.platform === 'win32' ? `${con.exe}.exe` : con.exe)
  // The whoosh: pink noise, filtered and swelled (made here: nothing to license)
  const whoosh = join(dir, 'whoosh.wav')
  await ffmpeg(['-f', 'lavfi', '-i', 'anoisesrc=d=0.5:c=pink:r=48000:a=0.5', '-af',
    'highpass=f=500,lowpass=f=6000,afade=t=in:curve=exp:d=0.22,afade=t=out:st=0.22:d=0.28,volume=0.55', '-ac', '2', whoosh])   // (the user's level, 2026-12-15)
  return { dir, con, rom, port, whoosh, segs: {} }
}

// A video's pieces: each matchup's cover held (a still part), sliding out over its first clip and in over the clip
// before; and a play's clip — wide, with its chip (the site's words for the play, in the colours of the side that made
// it); upright (the Shorts and a series' Top 10), in the Series Clips' look. A play's clips come from its game's
// highlights.bin, downloaded as <game id>.bin.
// view (upright alone): (mi, play) → what the play's picture goes in
function makeLook(ctx, scx, pre, view) {
  const { dir, con, port, rom, whoosh, segs } = ctx
  const slides = {}, holds = {}
  const cover = (scene, mi) => slides[`${scene}${mi}`] ??= overlay(scx, scene, mi, join(dir, `${pre}m${mi}-${scene}`))
  const hold = (mi, seconds = HOLD) => holds[mi] ??= (async () => {
    const png = join(dir, `${pre}m${mi}-hold.png`), part = join(dir, `${pre}m${mi}-hold.mp4`)
    await writeFile(png, await scx.shot('hold', mi, 0, false))
    await still(png, seconds, part)
    return part
  })()
  const playClip = async (mi, play, out, { reveal, next }) => {
    segs[play.game_id] ??= readHighlights(await readFile(join(dir, `${play.game_id}.bin`)))
    if (view) {
      const seg = segs[play.game_id][play.clip], base = reveal || next != null ? join(dir, 'base.mp4') : out
      const { length, tail } = await playClip94(ctx, scx, dir, seg, play, view(mi, play), PLAY_UPRIGHT, base,
        { tail: seg.kind === 'goal' ? TAIL : 0, volume: GAME_VOLUME, codec: base === out ? VIDEO : ROUGH })
      if (base !== out) await covers(base, length, whoosh, {
        reveal: reveal ? { frames: await cover('out', mi) } : null,
        cover: next != null ? { frames: await cover('in', next), length: scx.lengths.in } : null,
      }, out)
      return tail
    }
    // (its chip: the site's words for it and the side that made it; a site from before chips, the reel's title)
    const label = join(dir, 'label.png'), chip = { label: play.chip ?? play.title.split(' · ')[0], who: play.who ?? null }
    await writeFile(label, await scx.shot('chip', chip, 0, true))
    return clip(dir, con, port, rom, segs[play.game_id][play.clip], play, label, whoosh, out, {
      reveal: reveal ? { frames: await cover('out', mi) } : null,
      cover: next != null ? { frames: await cover('in', next), length: scx.lengths.in } : null,
    })
  }
  return { sc: scx, hold, playClip }
}

// A week's video and its Shorts; shorts_only (a week with few season games: the site's rule): the Shorts alone, `video` null
async function weekly(job) {
  job.shorts ??= []   // (a site from before Shorts sends none)
  // Everything first: the links last 2 minutes
  log(`${job.league.name} · ${job.games.length} games · ${job.matchups.length} matchups`)
  // (every game's highlights: the Shorts draw on all their plays; only the video's games without Shorts to make)
  const played = new Set(job.shorts.length ? job.games.map(g => g.id) : job.matchups.flatMap(m => m.plays.map(p => p.game_id)))
  const ctx = await setup(job, job.games.filter(g => played.has(g.id)).map(g => [g.highlights, `${g.id}.bin`]))
  const { dir, whoosh } = ctx

  const span = range(job.week.start, job.week.end)
  // A matchup's record that week, left first: 2 – 0 SWEEP (one won them all, 2+ games), 1 – 1 SPLIT, else SERIES
  const record = m => {
    const { left: l, right: r, ties: t } = m.record
    return { big: t ? `${l} – ${r} – ${t}` : `${l} – ${r}`, sm: m.games > 1 && (l === m.games || r === m.games) ? 'Sweep' : l === r ? 'Split' : 'Series' }
  }
  // the wall: each side once (teams, or the coaches in a tournament league), in the order they first played
  const sides = [...new Map(job.matchups.flatMap(m => [m.left, m.right]).map(s => [s.team ?? s.coach, s])).values()]
  const duo = sides.length === 2
  const sceneJob = {
    league: job.league.name, range: span, teams: sides,
    games: job.matchups.map(m => ({ away: m.left, home: m.right, top: job.league.name, ...record(m) })),
  }
  const sc = await scenes(sceneJob)
  try {
    const total = job.matchups.reduce((x, m) => x + m.plays.length, 0)
    let done = 0
    const parts = [join(dir, 'intro.mp4')], starts = []   // starts: each matchup's first part (its cover's hold)
    const tails = []                                      // goals' horns running on: { file, after: the parts before it }
    // (the Shorts' plays, in the Series Clips' look: the game's own two sides, whichever way round the matchup is)
    const view = (mi, play) => {
      const m = job.matchups[mi], g = job.games.find(x => x.id === play.game_id), [away, home] = g.away.coach === m.left.coach ? [m.left, m.right] : [m.right, m.left]
      return { top: job.league.name, away, home, side: play.side, label: play.chip, player: play.player, before: play.before, after: play.after }
    }
    const { hold, playClip } = makeLook(ctx, sc, '')

    // Short 1 (upright; also the file for X, TikTok and Instagram): the thumbnail's picture a split second (X and TikTok
    // show a video's first frame before it plays), the teaser — the week's best goal — then the intro, each other play
    // behind its matchup's cover (two teams: no covers, play after play), the end screen at 5 seconds
    const shortCut = async (lk, name, picks, teaser) => {
      const posterPng = join(dir, `${name}-poster.png`), poster = join(dir, `${name}-poster.mp4`)
      await writeFile(posterPng, await lk.sc.shot('intro', 0, lk.sc.lengths.still, false))
      await still(posterPng, X_POSTER, poster)
      const cutParts = [poster], cutTails = []
      if (teaser) {
        const out = join(dir, `${name}-teaser.mp4`)
        const tail = await lk.playClip(teaser.mi, teaser.play, out, {})
        cutParts.push(out)
        if (tail) cutTails.push({ file: tail, after: cutParts.length })
      }
      const introPart = join(dir, `${name}-intro.mp4`)
      cutParts.push(introPart)
      for (const [k, { mi, play }] of picks.entries()) {
        if (!duo) cutParts.push(await lk.hold(mi))
        const out = join(dir, `${name}${k}.mp4`)
        const tail = await lk.playClip(mi, play, out, { reveal: !duo, next: duo ? null : picks[k + 1]?.mi ?? null })
        cutParts.push(out)
        if (tail) cutTails.push({ file: tail, after: cutParts.length })
      }
      await intro(lk.sc, whoosh, introPart, { next: duo && cutParts[cutParts.indexOf(introPart) + 1] })
      const cutEnd = join(dir, `${name}-end.mp4`)
      await endScreen(lk.sc, cutParts[cutParts.length - 1], whoosh, cutEnd, X_END)
      cutParts.push(cutEnd)
      const { file, at: cutAt } = await finishVideo(dir, name, cutParts, cutTails)
      log(`${name}: ${picks.length + (teaser ? 1 : 0)} plays, ${clock(cutAt(cutParts.length))}`)
      return { file }
    }

    let video = null, chapters, length
    if (!job.shorts_only) {
    for (const [mi, m] of job.matchups.entries()) {
      starts.push(parts.length)
      if (!duo) parts.push(await hold(mi))
      for (const [ci, play] of m.plays.entries()) {
        done++
        await api('progress', { id: job.id, progress: `Clip ${done} of ${total}`, pct: Math.round(done / total * 100) })
        const out = join(dir, `m${mi}-c${ci}.mp4`)
        const tail = await playClip(mi, play, out, { reveal: !duo && ci === 0, next: ci === m.plays.length - 1 && job.matchups[mi + 1] ? mi + 1 : null })
        parts.push(out)
        if (tail) tails.push({ file: tail, after: parts.length })   // (laid over what follows this part)
        log(`clip ${done}/${total}`)
      }
    }
    await intro(sc, whoosh, parts[0], { next: duo && parts[1] })
    const end = join(dir, 'end.mp4')
    await endScreen(sc, parts[parts.length - 1], whoosh, end)
    parts.push(end)
    const { file, at } = await finishVideo(dir, 'video', parts, tails)
    video = file
    length = Math.round(at(parts.length))
    // Where each matchup starts (from the moment its cover slides in; kept by the site for jumping to a game — the
    // description has no timestamps, the user's call)
    chapters = job.matchups.map((m, mi) => ({ game_id: m.plays[0].game_id, start: mi ? Math.max(0, Math.round(at(starts[mi]) - sc.lengths.in)) : 0 }))
    }

    // The Shorts (none when the week has them already: a Make Again of the weekly video leaves them), upright — their
    // own scene page at 1080 × 1920, the game's picture across the width under the frame
    const shorts = []                                     // [{ slot, file, publish_at }]
    if (job.shorts.length) {
    // Short 1, 5 plays: the week's best goal (an overtime winner first), then the game-winning goals one per pairing in
    // turn, from the first (whose cover the intro ends on); a week with fewer filled from its other plays
    const matchupOf = id => job.matchups.findIndex(m => m.game_ids.includes(id))
    const pool = job.games.flatMap(g => g.pool.map(play => ({ mi: matchupOf(g.id), play: { ...play, game_id: g.id } }))).filter(p => p.mi >= 0)
    const key = p => `${p.play.game_id}:${p.play.clip}`
    const gwgs = []
    for (let r = 0; r < Math.max(...job.matchups.map(m => m.plays.length)); r++)
      for (const [mi, m] of job.matchups.entries()) if (m.plays[r]) gwgs.push({ mi, play: m.plays[r] })
    const ot = new Set(job.games.filter(g => g.ot).map(g => g.id))
    const teaser = gwgs.find(p => ot.has(p.play.game_id)) ?? gwgs[0]
    const picks = [...gwgs, ...pool].filter((p, i, all) => key(p) !== key(teaser) && all.findIndex(q => key(q) === key(p)) === i).slice(0, SHORT_PLAYS - 1)
    // (the first after the intro is the first pairing's when it has one: the intro ends on its cover)
    const first = picks.findIndex(p => p.mi === 0)
    if (first > 0) picks.unshift(...picks.splice(first, 1))
    await api('progress', { id: job.id, progress: 'Short 1', pct: 100 })
    const vsc = await scenes(sceneJob, true)
    try {
      const upright = makeLook(ctx, vsc, 'v-', view)
      shorts.push({ ...job.shorts[0], ...await shortCut(upright, 'short1', picks, teaser) })

      // Shorts 2 and 3: the week's other plays (every game's, Short 1's left out) shuffled, 5 a Short, never one twice —
      // as many as there are slots and full fives. Each in the upright frame (the matchup above, the play's name under),
      // no intro, the end screen at 5 seconds.
      const inShort1 = new Set([teaser, ...picks].map(key))
      const rest = pool.filter(p => !inShort1.has(key(p)))
      for (let i = rest.length - 1; i > 0; i--) { const j = Math.floor(Math.random() * (i + 1)); [rest[i], rest[j]] = [rest[j], rest[i]] }
      const extra = Math.min(job.shorts.length - 1, Math.floor(rest.length / SHORT_PLAYS))
      for (let k = 0; k < extra; k++) {
        const slot = job.shorts[k + 1], name = `short${slot.slot}`
        await api('progress', { id: job.id, progress: `Short ${slot.slot}`, pct: 100 })
        const sParts = [], sTails = []
        for (const [c, { mi, play }] of rest.slice(k * SHORT_PLAYS, (k + 1) * SHORT_PLAYS).entries()) {
          const out = join(dir, `${name}-${c}.mp4`)
          const tail = await upright.playClip(mi, play, out, {})
          sParts.push(out)
          if (tail) sTails.push({ file: tail, after: sParts.length })
        }
        const sEnd = join(dir, `${name}-end.mp4`)
        await endScreen(vsc, sParts[sParts.length - 1], whoosh, sEnd, X_END)
        sParts.push(sEnd)
        const { file, at: sAt } = await finishVideo(dir, name, sParts, sTails)
        log(`${name}: ${SHORT_PLAYS} plays, ${clock(sAt(sParts.length))}`)
        shorts.push({ ...slot, file })
      }
    } finally { await vsc.close() }
    }

    // (the user's title: "NHL 94" first, as people search it)
    // (the texts name the league by its tag, "CLG (2026)"; the pictures keep its name)
    const title = `NHL 94 Top Plays of the Week · ${job.league.tag} · ${span}`
    // (the user's wording: the standings link, the Discord, the site, three hashtags — YouTube shows the first three)
    const description = [`View Standings ${job.league.standings}`, '', FOOTER, '', '#NHL94 #NHL #esports'].join('\n')
    await writeFile(join(dir, 'title.txt'), title)
    await writeFile(join(dir, 'description.txt'), description)
    // the thumbnail: the intro with its title landed (a JPEG: YouTube takes 2 MB at most)
    const thumb = join(dir, 'thumb.jpg')
    await writeFile(join(dir, 'thumb.png'), await sc.shot('intro', 0, sc.lengths.still, false))
    await ffmpeg(['-i', join(dir, 'thumb.png'), '-q:v', '3', thumb])
    // the Shorts' own text: every one the same title; the full video linked once it's up (main loop)
    const shortTitle = `NHL94 Top Plays ${span} 🏒🔥`
    return { video, shorts, shortTitle, thumb, title, description, chapters, duration: length, tag: ctx.con.tag }
  } finally { await sc.close() }
}

// A replay chunk (the site's lib/replays.ts): "NHLR", the header's length, the header (its start, frames, play — the
// opening faceoff's frame, once known — quick, part), the state and the buttons gzipped (its extra states unread)
function readChunk(b) {
  if (b.subarray(0, 4).toString() !== 'NHLR') throw new Error('not a replay chunk')
  const n = b.readUInt32LE(4), h = JSON.parse(b.subarray(8, 8 + n).toString())
  const at = 8 + n, pads = gunzipSync(b.subarray(at + h.state, at + h.state + h.pads))
  return { ...h, state: gunzipSync(b.subarray(at, at + h.state)), pads: new Uint32Array(pads.buffer.slice(pads.byteOffset, pads.byteOffset + pads.length)) }
}
// A WAV's format and its PCM (16-bit)
function wavData(wav) {
  let p = 12, fmt = 0
  while (p + 8 <= wav.length) {
    const id = wav.toString('ascii', p, p + 4), n = wav.readUInt32LE(p + 4)
    if (id === 'fmt ') fmt = p + 8
    if (id === 'data') return { ch: wav.readUInt16LE(fmt + 2), rate: wav.readUInt32LE(fmt + 4), pcm: wav.subarray(p + 8, p + 8 + Math.min(n, wav.length - p - 8)) }
    p += 8 + n + (n & 1)
  }
  throw new Error('not a WAV')
}
const wavHead = (ch, rate, bytes) => {
  const h = Buffer.alloc(44)
  h.write('RIFF', 0); h.writeUInt32LE(36 + bytes, 4); h.write('WAVEfmt ', 8); h.writeUInt32LE(16, 16); h.writeUInt16LE(1, 20)
  h.writeUInt16LE(ch, 22); h.writeUInt32LE(rate, 24); h.writeUInt32LE(rate * ch * 2, 28); h.writeUInt16LE(ch * 2, 32); h.writeUInt16LE(16, 34)
  h.write('data', 36); h.writeUInt32LE(bytes, 40)
  return h
}

// A whole game from its replay: each chunk played from its own state (so no file is ever the whole game's frames —
// a chunk's are about 1.5 GB), from the chunk with the opening faceoff (cut to it) to the final chunk (a second past
// the final whistle), intermissions as played; a rejoined game's parts one after the other. The pictures are encoded
// a chunk at a time and joined; the sound is joined into one track (one encode: no gaps between chunks).
const FADE_IN = 54   // frames
async function playGame({ dir, con, port, rom }, game, out) {
  const chunks = (await Promise.all(game.replay.map((_, k) => readFile(join(dir, `${game.id}-r${k}.bin`))))).map(readChunk).sort((a, b) => a.n - b.n)
  // (from the opening faceoff, past the game's own fade in from black)
  const faceoff = chunks.find(c => c.play != null)?.play, play = faceoff == null ? null : faceoff + FADE_IN
  const from = Math.max(0, chunks.findIndex(c => play != null && !c.part && c.start + c.frames > play))
  const pieces = [], pcm = join(dir, `${game.id}.pcm`)
  let fmt = null
  await writeFile(pcm, Buffer.alloc(0))
  for (let k = from; k < chunks.length; k++) {
    const c = chunks[k], raw = join(dir, 'game.rgb'), wav = join(dir, 'game.wav'), piece = join(dir, `${game.id}-p${k}.mp4`)
    await con.play(port, rom, dir, c, { args: [...(game.args ?? []), ...(c.quick ? ['--quick-boot'] : [])] }, c.start + c.frames, raw, wav)
    // (never a game with a piece missing: more than a second short fails the video)
    const got = Math.floor((await stat(raw)).size / RAW_FRAME)
    if (got < c.frames - 60) throw new Error(`game ${game.id}, chunk ${c.n}: ${got} of ${c.frames} frames played`)
    const skip = k === from && play != null ? Math.max(0, play - c.start) : 0
    await ffmpeg(['-f', 'rawvideo', '-pix_fmt', 'rgb24', '-s', '1280x224', '-framerate', String(con.fps), '-i', raw,
      '-vf', `trim=start_frame=${skip},setpts=PTS-STARTPTS,${PICTURE}`, '-an', ...VIDEO, piece])
    const w = wavData(await readFile(wav))
    fmt ??= w
    const cut = Math.round(skip / con.fps * w.rate) * w.ch * 2
    await appendFile(pcm, w.pcm.subarray(Math.min(cut, w.pcm.length)))
    pieces.push(piece)
    await Promise.all([rm(raw), rm(wav)])
  }
  const list = join(dir, `${game.id}-pieces.txt`), sound = join(dir, `${game.id}.wav`), body = await readFile(pcm)
  await writeFile(list, pieces.map(p => `file '${p.replaceAll('\\', '/')}'`).join('\n'))
  await writeFile(sound, Buffer.concat([wavHead(fmt.ch, fmt.rate, body.length), body]))
  await ffmpeg(['-f', 'concat', '-safe', '0', '-i', list, '-i', sound, '-map', '0:v', '-map', '1:a', '-c:v', 'copy', ...AUDIO, '-shortest', out])
  await Promise.all([...pieces.map(p => rm(p)), rm(pcm), rm(sound), rm(list)])
}

// The theme under a part (the intro, a card, the end screen), faded out over its last second
async function withMusic(dir, part, out) {
  const len = await duration(part)
  await ffmpeg(['-i', part, '-stream_loop', '-1', '-i', join(dir, 'music.mp3'), '-filter_complex',
    `[1:a]aresample=48000,volume=${MUSIC_VOLUME},afade=t=out:st=${Math.max(0, len - 1).toFixed(2)}:d=1[m];[0:a][m]amix=inputs=2:duration=first:normalize=0,alimiter=limit=0.89:level=0[a]`,
    '-map', '0:v', '-map', '[a]', '-c:v', 'copy', ...AUDIO, out])
}

const CARD = 3              // a series video's game card, seconds
const TOP10_RANK = ['Penalty shot goal', 'Tying goal', 'Fight', 'Crossbar', 'Post', 'Injury', 'Penalty shot', 'Goal']

// A playoff series' video (spoiler-free): its intro (the two sides, PLAYOFFS · the round, the matchup), then each game
// (Game 1 straight after the intro) behind its card (Game 3, 2 – 0; a game with no replay: its card, saying so) in full, its own sound
// at full; the theme only under the intro, cards and end screen. Chapters: Game 1 at 0:00 (YouTube drops every
// chapter if one is under 10 s), each next game at its card. And its Top 10 Short when the job asks (job.top10).
async function series(job) {
  log(`${job.title} · ${job.games.length} games`)
  const ctx = await setup(job, job.games.flatMap(g => [
    ...g.replay.map((url, k) => [url, `${g.id}-r${k}.bin`]),
    ...(g.highlights ? [[g.highlights, `${g.id}.bin`]] : []),
  ]))
  const { dir, whoosh } = ctx
  const vs = `${job.names.left} vs ${job.names.right}`
  const sceneJob = {
    league: job.league.name, range: vs, words: ['Playoffs', job.round], teams: [job.left, job.right],
    games: [
      ...job.games.map(g => ({ away: job.left, home: job.right, top: job.round, big: g.card.big, sm: g.forfeit ? `${g.card.sm} · Forfeit` : !g.replay.length ? `${g.card.sm} · No replay` : g.card.sm })),
      // (the thumbnail: the matchup, no score)
      { away: job.left, home: job.right, top: job.round, big: 'vs', sm: 'Playoffs' },
    ],
  }
  const vsCard = job.games.length
  const sc = await scenes(sceneJob)
  try {
    const parts = [], starts = []
    const intro0 = join(dir, 'intro-raw.mp4'), introPart = join(dir, 'intro.mp4')
    parts.push(introPart)
    const look = makeLook(ctx, sc, '')
    for (const [i, g] of job.games.entries()) {
      await api('progress', { id: job.id, progress: `Game ${i + 1} of ${job.games.length}`, pct: Math.round(i / job.games.length * 100) })
      starts.push(parts.length)
      // (Game 1 comes straight after the intro, which just showed its two teams; with no replay its card says so)
      if (i || !g.replay.length) {
        const card = join(dir, `card${i}.mp4`)
        await withMusic(dir, await look.hold(i, CARD), card)
        parts.push(card)
      }
      if (!g.replay.length) continue
      const out = join(dir, `game${i}.mp4`)
      await playGame(ctx, g, out)
      parts.push(out)
      log(`game ${i + 1}/${job.games.length}: ${clock(await duration(out))}`)
    }
    await intro(sc, whoosh, intro0, { next: parts[1] })
    await withMusic(dir, intro0, introPart)
    const end0 = join(dir, 'end-raw.mp4'), end = join(dir, 'end.mp4')
    await endScreen(sc, parts[parts.length - 1], whoosh, end0)
    await withMusic(dir, end0, end)
    parts.push(end)
    // joined as they are (each already has its sound), the file ready to stream from its start
    const lengths = await Promise.all(parts.map(duration)), at = i => lengths.slice(0, i).reduce((x, y) => x + y, 0)
    const list = join(dir, 'parts.txt'), video = join(dir, 'video.mp4')
    await writeFile(list, parts.map(p => `file '${p.replaceAll('\\', '/')}'`).join('\n'))
    await ffmpeg(['-f', 'concat', '-safe', '0', '-i', list, '-c', 'copy', '-movflags', '+faststart', video])
    await louden(video)
    const chapters = job.games.map((g, i) => ({ game_id: g.id, start: i ? Math.round(at(starts[i])) : 0 }))
    const description = [`View Bracket ${job.league.bracket}`, '', FOOTER, '', '#NHL94 #NHL #esports', '',
      ...chapters.map((c, i) => `${clock(c.start)} Game ${i + 1}`)].join('\n')
    // the thumbnail: the matchup's cover, no score
    const thumb = join(dir, 'thumb.jpg')
    await writeFile(join(dir, 'thumb.png'), await sc.shot('hold', vsCard, 0, false))
    await ffmpeg(['-i', join(dir, 'thumb.png'), '-q:v', '3', thumb])
    const top10 = job.top10 ? await topTen(ctx, job, sceneJob) : null
    return { video, top10, thumb, title: job.title, description, chapters, duration: Math.round(at(parts.length)), tag: ctx.con.tag }
  } finally { await sc.close() }
}

// A series' Top 10 (upright, a Short): every game's game-winning goal and the series' best other moments to make 10,
// in game order, counted #10 → #1 — the series-winning goal always #1 — each in the Series Clips' look with its number in the
// score's place; the intro (TOP 10 · PLAYS), the end screen at 5 seconds
async function topTen(ctx, job, sceneJob) {
  const { dir, whoosh } = ctx
  const all = job.games.flatMap((g, gi) => g.pool.map(play => ({ gi, play: { ...play, game_id: g.id } })))
  const gwg = all.filter(p => p.play.title.startsWith('Game-winning goal'))
  const last = gwg.findLast(p => p.gi === job.games.length - 1) ?? gwg.at(-1)
  const rank = p => { const i = TOP10_RANK.findIndex(t => p.play.title.startsWith(t)); return i < 0 ? TOP10_RANK.length : i }
  const rest = all.filter(p => !gwg.includes(p)).sort((a, b) => rank(a) - rank(b) || a.gi - b.gi || a.play.clip - b.play.clip)
  const picks = [...gwg.filter(p => p !== last), ...rest].slice(0, last ? 9 : 10)
    .sort((a, b) => a.gi - b.gi || a.play.clip - b.play.clip)
  if (last) picks.push(last)
  if (!picks.length) return null
  await api('progress', { id: job.id, progress: 'Top 10', pct: 100 })
  const vsc = await scenes({ ...sceneJob, words: ['Top 10', 'Plays'], range: `${sceneJob.range} · ${job.round}` }, true)
  try {
    // (each side in its place the whole countdown, whoever was home that game)
    const view = (num, play) => ({ top: `${job.round} · Game ${job.games.findIndex(g => g.id === play.game_id) + 1}`, away: job.left, home: job.right, num, side: play.who && (play.who.coach === job.left.coach ? 'away' : 'home'), label: play.chip, player: play.player })
    const upright = makeLook(ctx, vsc, 't-', view)
    const vIntro = join(dir, 'top10-intro.mp4'), parts = [vIntro], tails = []
    for (const [k, p] of picks.entries()) {
      const out = join(dir, `top10-${k}.mp4`)
      const tail = await upright.playClip(picks.length - k, p.play, out, {})
      parts.push(out)
      if (tail) tails.push({ file: tail, after: parts.length })
    }
    // (its title there from the first picture, which is also what X and TikTok show before it plays)
    await intro(vsc, whoosh, vIntro, { next: parts[1], from: vsc.lengths.landed })
    const end = join(dir, 'top10-end.mp4')
    await endScreen(vsc, parts[parts.length - 1], whoosh, end, X_END)
    parts.push(end)
    const { file, at } = await finishVideo(dir, 'top10', parts, tails)
    log(`top10: ${picks.length} plays, ${clock(at(parts.length))}`)
    return file
  } finally { await vsc.close() }
}

// YouTube: an access token from the channel's lasting permission (tools/youtube-signin.mjs kept it as secrets)
async function youtubeToken() {
  const res = await fetch('https://oauth2.googleapis.com/token', {
    method: 'POST', headers: { 'content-type': 'application/x-www-form-urlencoded' },
    body: new URLSearchParams({ client_id: process.env.YT_CLIENT_ID, client_secret: process.env.YT_CLIENT_SECRET, refresh_token: process.env.YT_REFRESH_TOKEN, grant_type: 'refresh_token' }),
  })
  const t = await res.json()
  if (!t.access_token) throw new Error(`YouTube sign-in refused (${t.error ?? res.status}): sign in again with tools/youtube-signin.mjs`)
  return t.access_token
}
// The video uploaded (one resumable session, sent whole), then its thumbnail; its YouTube id. publishAt: private until
// then and YouTube makes it public at that time (its scheduled publishing); none, or already past: public at once.
async function upload(made, publishAt) {
  const token = await youtubeToken(), auth = { authorization: `Bearer ${token}` }
  const size = (await stat(made.video)).size
  const status = publishAt ? { privacyStatus: 'private', publishAt } : { privacyStatus: 'public' }
  const start = await fetch('https://www.googleapis.com/upload/youtube/v3/videos?uploadType=resumable&part=snippet,status', {
    method: 'POST', headers: { ...auth, 'content-type': 'application/json; charset=UTF-8', 'x-upload-content-type': 'video/mp4', 'x-upload-content-length': String(size) },
    body: JSON.stringify({
      snippet: { title: made.title.slice(0, 100), description: made.description.slice(0, 4900), categoryId: '20', tags: ['NHL 94', 'NHL94', 'retro hockey', made.tag, 'League 94'] },
      status: { ...status, selfDeclaredMadeForKids: false },
    }),
  })
  if (!start.ok) {
    const text = await start.text()
    // (the channel's daily upload limit: the job leaves it waiting rather than failed)
    throw Object.assign(new Error(`YouTube refused the upload (${start.status}): ${text.slice(0, 200)}`), { limit: /uploadLimitExceeded|exceeded the number of videos/.test(text) })
  }
  // (streamed from the disk: a series video is gigabytes)
  const sent = await fetch(start.headers.get('location'), { method: 'PUT', headers: { ...auth, 'content-type': 'video/mp4', 'content-length': String(size) }, body: Readable.toWeb(createReadStream(made.video)), duplex: 'half' })
  const video = await sent.json()
  if (!sent.ok || !video.id) throw new Error(`YouTube upload failed (${sent.status}): ${JSON.stringify(video).slice(0, 200)}`)
  // (a thumbnail that doesn't go leaves YouTube's own frame)
  const thumb = await fetch(`https://www.googleapis.com/upload/youtube/v3/thumbnails/set?videoId=${video.id}`, { method: 'POST', headers: { ...auth, 'content-type': 'image/jpeg' }, body: await readFile(made.thumb) })
  if (!thumb.ok) log(`thumbnail not set (${thumb.status})`)
  return video.id
}

// An upright video's thumbnail, a frame of its file: Short 1 and a Top 10 open on their title card; Shorts 2 and 3, their
// first play with its name (2.6 s in, about where a goal goes in). Left to itself YouTube also shows the end screen's logo
// wall coming in (the user, 2026-12-27).
async function uprightThumb(file, kind, slot) {
  const thumb = file.replace(/\.mp4$/, '-thumb.jpg')
  await ffmpeg(['-ss', kind === 'top10' || slot === 1 ? '0.1' : '2.6', '-i', file, '-frames:v', '1', '-q:v', '3', thumb])
  return thumb
}

// A Short's or Top 10's description: linking its video (a week of Shorts only: the standings) and, a Top 10, the bracket
const shortText = (kind, videoId, bracket, standings) => [kind === 'top10' ? `Full series: https://youtu.be/${videoId}` : videoId ? `Full highlights: https://youtu.be/${videoId}` : `View Standings ${standings}`,
  ...(kind === 'top10' ? [`View Bracket ${bracket}`] : []), '', FOOTER, '', '#NHL94 #NHL #esports'].join('\n')
const later = at => at && new Date(at).getTime() > Date.now() + 60_000 ? new Date(at).toISOString() : null

// Every video waiting, one after another, until the site has none left (or the day's uploads are used): several
// leagues on the same video day are all made that morning. A failed one is marked and the next one goes on; one
// YouTube refuses for the day waits, and the run stops (the site gives nothing more for a while).
let made1 = 0
if (PREVIEW) {
  const [league_id, week_start, only] = PREVIEW.split(' '), { job } = await api('preview', { league_id, week_start, shorts_only: only === 'shorts' })
  const made = await weekly(job)
  log(`made ${made.video ? `${made.video} (${clock(made.duration)}) and ` : ''}${made.shorts.map(s => s.file).join(', ')}`)
}
for (; !PREVIEW;) {
const { job } = await api('claim', { only: ONLY })
if (!job) { log(made1 ? `Done: ${made1} made.` : 'Nothing waiting.'); break }
made1++
if (job.kind === 'clips') {
  try { await seriesClips(job); log(`${job.name}: ready`) } catch (err) {
    log('failed:', err.message)
    await api('finish', { id: job.id, kind: 'clips', status: 'failed', error: err.message }).catch(() => {})
    process.exitCode = 1
  }
  continue
}
if (job.kind === 'upload') {
  // a Short left waiting: its saved file uploaded as it is (its time passed: public at once)
  try {
    const file = join(WORK, `${job.id}.mp4`)
    await mkdir(WORK, { recursive: true })
    await download(job.file, file)
    const thumb = await uprightThumb(file, job.short, job.slot)
    const at = later(job.publish_at)
    const sid = await upload({ video: file, thumb, title: job.title, description: shortText(job.short, job.parent_youtube_id, job.bracket, job.standings), tag: CONSOLES[job.console]?.tag ?? 'NHL 94' }, at)
    log(`${job.short} uploaded: https://www.youtube.com/shorts/${sid}${at ? ` (public at ${at})` : ''}`)
    await rm(file, { force: true })
    await api('finish', { id: job.id, status: at ? 'scheduled' : 'public', youtube_id: sid, title: job.title, duration: job.duration })
  } catch (err) {
    log('upload failed:', err.message)
    await api('finish', err.limit ? { id: job.id, status: 'waiting' } : { id: job.id, status: 'failed', error: err.message }).catch(() => {})
    if (err.limit) break
  }
  continue
}
try {
  const made = job.kind === 'series' ? await series(job) : await weekly(job)
  log(made.video ? `made ${made.video} (${clock(made.duration)})` : `made ${made.shorts.length} Shorts, no weekly video`)
  const details = { title: made.title, chapters: made.chapters, duration: made.duration }
  if (!process.env.YT_REFRESH_TOKEN) {
    // (not signed in — a local test run: the video is left in its folder)
    await api('finish', { id: job.id, status: 'failed', error: `Made${made.video ? ` (${clock(made.duration)})` : ''}, not uploaded: the channel isn't connected here.`, ...details })
  } else {
    // (its time a minute or more away: scheduled; else — a late render, a Make Again — public at once)
    const publishAt = later(job.publish_at)
    let id = null   // (a week of Shorts only: no video of its own)
    if (made.video) try { id = await upload(made, publishAt) } catch (err) {
      if (!err.limit) throw err
      // refused for the day: back in line (made again once there's room)
      log('not uploaded: the daily upload limit')
      await api('finish', { id: job.id, status: 'waiting' })
      break
    }
    if (id) log(`uploaded https://www.youtube.com/watch?v=${id}${publishAt ? ` (public at ${publishAt})` : ''}`)
    // The week's Shorts, each scheduled for its slot (passed: public at once), linking the full video — or a series'
    // Top 10, at the series video's time, linking it and the bracket; each its own row on the site and its file kept
    // for the download. One YouTube refuses for the day keeps its file and waits for a later run; one that fails
    // otherwise is marked failed, its file kept for Broadcasting's Retry; the rest go on.
    const shorts = job.kind === 'series'
      ? (made.top10 ? [{ slot: 1, file: made.top10, publish_at: job.publish_at, kind: 'top10', title: job.top10Title }] : [])
      : made.shorts.map(s => ({ ...s, kind: 'short', title: made.shortTitle }))
    let full = false
    for (const s of shorts) {
      try {
        const at = later(s.publish_at)
        let sid = null, error
        if (!full) {
          try { sid = await upload({ video: s.file, thumb: await uprightThumb(s.file, s.kind, s.slot), title: s.title, description: shortText(s.kind, id, job.league?.bracket, job.league?.standings), tag: made.tag }, at) } catch (err) {
            if (err.limit) full = true
            else error = err.message
          }
        }
        log(sid ? `${s.kind} ${s.slot}: https://www.youtube.com/shorts/${sid}${at ? ` (public at ${at})` : ''}` : `${s.kind} ${s.slot}: ${error ? `not uploaded: ${error}` : 'waiting (the daily upload limit)'}`)
        const body = await readFile(s.file)
        const { short_id, url } = await api('short', { id: job.id, slot: s.slot, kind: s.kind, size: body.length, youtube_id: sid ?? undefined, status: sid ? (at ? 'scheduled' : 'public') : error ? 'failed' : 'waiting', error, title: s.title, publish_at: s.publish_at, duration: Math.round(await duration(s.file)) })
        // (three tries: without its file, one still to upload can't be)
        for (let tries = 3; tries--;) {
          const put = await fetch(url, { method: 'PUT', body }).catch(err => ({ status: err.message }))
          if (put.ok) { await api('shortfile', { id: short_id }); break }
          log(`${s.kind} ${s.slot} file not saved: ${put.status}`)
          if (tries) await new Promise(ok => setTimeout(ok, 5000))
        }
      } catch (err) { log(`${s.kind} ${s.slot} not saved:`, err.message) }
    }
    await api('finish', { id: job.id, status: publishAt ? 'scheduled' : 'public', youtube_id: id, ...details })
    if (full) break
  }
} catch (err) {
  log('failed:', err.message)
  await api('finish', { id: job.id, status: 'failed', error: err.message }).catch(() => {})
  process.exitCode = 1
}
}
