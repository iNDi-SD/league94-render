# league94-render

Makes League 94's YouTube videos: the weekly highlights of a league and whole playoff series. It also makes Series
Clips: each goal, injury, post and penalty shot of two coaches' games as a short upright clip, given back to the site.

`render.mjs` asks the site for the next waiting video, gets 2-minute links to what it needs (the game, the
highlight clips), plays each clip in the game headless, draws the intro and the team covers from `scene.html` in a
headless browser, puts it all together with ffmpeg and reports back. Nothing private lives here: the one secret,
`RENDER_SECRET`, is a GitHub secret.

```
npm ci && npx playwright-core install chromium
SITE=https://www.league94.com RENDER_SECRET=… node render.mjs
```

Needs Node 24 and ffmpeg (`FFMPEG` to point at it if it isn't on the path; `CHROMIUM` at a browser already installed).
