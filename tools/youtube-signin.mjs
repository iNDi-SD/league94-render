// One time: signs the render job in to the YouTube channel and keeps the permission as the repo's GitHub secrets
// (YT_CLIENT_ID, YT_CLIENT_SECRET, YT_REFRESH_TOKEN). Google's own page opens in the browser; whoever owns the
// channel signs in and allows. Nothing is printed or written to disk.
//   node tools/youtube-signin.mjs <the Google client JSON (Desktop app)> <owner/repo>
import { createServer } from 'node:http'
import { readFileSync } from 'node:fs'
import { spawn, spawnSync } from 'node:child_process'
import { createHash, randomBytes } from 'node:crypto'

const [file, repo] = process.argv.slice(2)
if (!file || !repo) throw new Error('usage: node tools/youtube-signin.mjs <client.json> <owner/repo>')
const { installed: client } = JSON.parse(readFileSync(file, 'utf8'))
if (!client?.client_id || !client.client_secret) throw new Error('Not a Desktop app client file.')
const SCOPES = 'https://www.googleapis.com/auth/youtube.upload https://www.googleapis.com/auth/youtube'
const verifier = randomBytes(48).toString('base64url'), state = randomBytes(16).toString('hex')
const challenge = createHash('sha256').update(verifier).digest('base64url')

const secret = (name, value) => {
  const r = spawnSync('gh', ['secret', 'set', name, '--repo', repo], { input: value })
  if (r.status) throw new Error(`gh secret set ${name} failed: ${r.stderr}`)
}

const server = createServer(async (req, res) => {
  const url = new URL(req.url, 'http://localhost')
  if (url.pathname !== '/') { res.writeHead(404).end(); return }
  const done = (msg, ok) => { res.writeHead(200, { 'content-type': 'text/html' }).end(`<p style="font:18px sans-serif">${msg}</p>`); server.close(); process.exitCode = ok ? 0 : 1; console.log(msg) }
  if (url.searchParams.get('state') !== state || !url.searchParams.get('code')) return done(`Not signed in: ${url.searchParams.get('error') ?? 'no code'}.`, false)
  const token = await fetch('https://oauth2.googleapis.com/token', {
    method: 'POST', headers: { 'content-type': 'application/x-www-form-urlencoded' },
    body: new URLSearchParams({ code: url.searchParams.get('code'), client_id: client.client_id, client_secret: client.client_secret,
      redirect_uri: redirect, grant_type: 'authorization_code', code_verifier: verifier }),
  }).then(r => r.json())
  if (!token.refresh_token) return done(`Not signed in: Google gave no lasting permission (${token.error ?? 'no refresh token'}).`, false)
  secret('YT_CLIENT_ID', client.client_id)
  secret('YT_CLIENT_SECRET', client.client_secret)
  secret('YT_REFRESH_TOKEN', token.refresh_token)
  done('Signed in. The render job can upload to the channel now — you can close this tab.', true)
})
let redirect
server.listen(0, '127.0.0.1', () => {
  redirect = `http://127.0.0.1:${server.address().port}`
  const auth = 'https://accounts.google.com/o/oauth2/v2/auth?' + new URLSearchParams({
    client_id: client.client_id, redirect_uri: redirect, response_type: 'code', scope: SCOPES,
    access_type: 'offline', prompt: 'consent', state, code_challenge: challenge, code_challenge_method: 'S256',
  })
  console.log(`Sign in here (opening in the browser):\n${auth}`)
  spawn('powershell', ['-NoProfile', '-Command', `Start-Process '${auth}'`], { stdio: 'ignore', detached: true }).unref()
})
